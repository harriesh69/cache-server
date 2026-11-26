package proxy

import (
	"bufio"
	"errors"
	"net"
	"sync/atomic"
	"time"

	"github.com/harriesh69/cache-server/proxy/internal/resp"
)

// errNotSent means the command never reached the backend (the dial failed),
// so it is safe to retry on another node even for non-idempotent commands.
var errNotSent = errors.New("backend unreachable, command not sent")

type backendConn struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

// Backend is one cache node plus a pool of idle connections to it.
// Reusing connections avoids a TCP handshake per request.
type Backend struct {
	Addr        string
	idle        chan *backendConn
	dialTimeout time.Duration
	ioTimeout   time.Duration

	alive       atomic.Bool
	failures    atomic.Int32 // consecutive failed health checks
	requests    atomic.Uint64
	errorsCount atomic.Uint64
}

func newBackend(addr string, poolSize int, dialTimeout, ioTimeout time.Duration) *Backend {
	b := &Backend{
		Addr:        addr,
		idle:        make(chan *backendConn, poolSize),
		dialTimeout: dialTimeout,
		ioTimeout:   ioTimeout,
	}
	b.alive.Store(true) // optimistic until the first health check says otherwise
	return b
}

func (b *Backend) Alive() bool { return b.alive.Load() }

func (b *Backend) get() (c *backendConn, pooled bool, err error) {
	select {
	case c := <-b.idle:
		return c, true, nil
	default:
	}
	c, err = b.dial()
	return c, false, err
}

func (b *Backend) dial() (*backendConn, error) {
	conn, err := net.DialTimeout("tcp", b.Addr, b.dialTimeout)
	if err != nil {
		return nil, err
	}
	if tcp, ok := conn.(*net.TCPConn); ok {
		tcp.SetNoDelay(true)
	}
	return &backendConn{conn: conn, r: bufio.NewReader(conn), w: bufio.NewWriter(conn)}, nil
}

func (b *Backend) put(c *backendConn) {
	select {
	case b.idle <- c:
	default:
		c.conn.Close() // pool full
	}
}

// Do sends one encoded command and returns the reply. A connection that hit
// any error is closed rather than returned to the pool, because it may hold
// half a reply and would corrupt the next request.
//
// If a reused (pooled) connection fails, the node may have restarted or died
// since it was last used, so every idle connection is probably stale too:
// drop them all and retry once on a fresh connection. If that dial fails the
// caller gets errNotSent and fails over to another node.
//
// Trade-off: if the node processed the command and then died before
// replying, the retry can apply a non-idempotent command (LPUSH) twice.
// That is acceptable for a cache; a stricter design would only retry
// commands known to be idempotent.
func (b *Backend) Do(cmd []byte) (resp.Value, error) {
	b.requests.Add(1)
	c, pooled, err := b.get()
	if err != nil {
		b.errorsCount.Add(1)
		return resp.Value{}, errNotSent
	}
	v, err := b.roundTrip(c, cmd)
	if err != nil && pooled {
		b.closeIdle()
		if c, err = b.dial(); err != nil {
			b.errorsCount.Add(1)
			return resp.Value{}, errNotSent
		}
		v, err = b.roundTrip(c, cmd)
	}
	if err != nil {
		b.errorsCount.Add(1)
		return resp.Value{}, err
	}
	return v, nil
}

func (b *Backend) roundTrip(c *backendConn, cmd []byte) (resp.Value, error) {
	c.conn.SetDeadline(time.Now().Add(b.ioTimeout))
	_, err := c.w.Write(cmd)
	if err == nil {
		err = c.w.Flush()
	}
	var v resp.Value
	if err == nil {
		v, err = resp.ReadValue(c.r)
	}
	if err != nil {
		c.conn.Close()
		return resp.Value{}, err
	}
	b.put(c)
	return v, nil
}

func (b *Backend) closeIdle() {
	for {
		select {
		case c := <-b.idle:
			c.conn.Close()
		default:
			return
		}
	}
}
