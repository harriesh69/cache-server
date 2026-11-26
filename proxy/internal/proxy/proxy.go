// Package proxy shards Redis-protocol traffic across several cache nodes.
//
// Clients connect to the proxy as if it were a single server. For each
// command the proxy picks a node with consistent hashing on the key, forwards
// the command over a pooled connection and relays the reply. Health checks
// remove dead nodes from routing so their keys fall to the next node on the
// ring while every other key stays put.
package proxy

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/harriesh69/cache-server/proxy/internal/resp"
	"github.com/harriesh69/cache-server/proxy/internal/ring"
)

type Config struct {
	Nodes          []string
	VirtualNodes   int
	PoolSize       int
	HealthInterval time.Duration
	FailThreshold  int // consecutive failed checks before a node is marked down
	DialTimeout    time.Duration
	IOTimeout      time.Duration
	Logger         *slog.Logger
}

func (c *Config) defaults() {
	if c.VirtualNodes == 0 {
		c.VirtualNodes = 512
	}
	if c.PoolSize == 0 {
		c.PoolSize = 64
	}
	if c.HealthInterval == 0 {
		c.HealthInterval = time.Second
	}
	if c.FailThreshold == 0 {
		c.FailThreshold = 2
	}
	if c.DialTimeout == 0 {
		c.DialTimeout = 500 * time.Millisecond
	}
	if c.IOTimeout == 0 {
		c.IOTimeout = 2 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

type Proxy struct {
	cfg      Config
	ring     *ring.Ring
	backends map[string]*Backend
	order    []*Backend
	metrics  *metrics
	log      *slog.Logger

	mu      sync.Mutex
	clients map[net.Conn]struct{}
	wg      sync.WaitGroup
	closing atomic.Bool
}

func New(cfg Config) (*Proxy, error) {
	cfg.defaults()
	if len(cfg.Nodes) == 0 {
		return nil, errors.New("at least one node is required")
	}
	p := &Proxy{
		cfg:      cfg,
		ring:     ring.New(cfg.Nodes, cfg.VirtualNodes),
		backends: map[string]*Backend{},
		metrics:  newMetrics(),
		log:      cfg.Logger,
		clients:  map[net.Conn]struct{}{},
	}
	for _, addr := range cfg.Nodes {
		b := newBackend(addr, cfg.PoolSize, cfg.DialTimeout, cfg.IOTimeout)
		p.backends[addr] = b
		p.order = append(p.order, b)
	}
	return p, nil
}

func (p *Proxy) isAlive(addr string) bool { return p.backends[addr].Alive() }

// Serve accepts clients until ctx is cancelled, then waits for open client
// connections to finish their current command.
func (p *Proxy) Serve(ctx context.Context, ln net.Listener) error {
	go p.healthLoop(ctx)
	go func() {
		<-ctx.Done()
		p.closing.Store(true)
		ln.Close()
		p.mu.Lock()
		for c := range p.clients {
			// Wake blocked reads; handlers exit after finishing what they hold.
			c.SetReadDeadline(time.Now())
		}
		p.mu.Unlock()
	}()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if p.closing.Load() {
				p.wg.Wait()
				for _, b := range p.order {
					b.closeIdle()
				}
				return nil
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			return err
		}
		p.mu.Lock()
		p.clients[conn] = struct{}{}
		p.mu.Unlock()
		p.wg.Add(1)
		go p.handleClient(conn)
	}
}

func (p *Proxy) handleClient(conn net.Conn) {
	defer p.wg.Done()
	defer func() {
		p.mu.Lock()
		delete(p.clients, conn)
		p.mu.Unlock()
		conn.Close()
		p.metrics.clients.Add(-1)
	}()
	p.metrics.clients.Add(1)
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	for {
		args, err := resp.ReadCommand(r)
		if err != nil {
			if errors.Is(err, resp.ErrProtocol) {
				w.Write(resp.Error("ERR protocol error"))
				w.Flush()
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		start := time.Now()
		reply, quit := p.execute(args)
		p.metrics.observe(time.Since(start))
		w.Write(reply)
		// Only flush when no more pipelined commands are already buffered:
		// a client sending 16 commands at once gets 16 replies in one write.
		if r.Buffered() == 0 {
			if err := w.Flush(); err != nil {
				return
			}
		}
		if quit || p.closing.Load() {
			w.Flush()
			return
		}
	}
}

// Commands whose first argument is a single key.
var singleKey = map[string]bool{
	"GET": true, "SET": true, "TYPE": true, "EXPIRE": true, "PEXPIRE": true,
	"TTL": true, "PTTL": true, "PERSIST": true,
	"LGET": true, "LLEN": true, "LPUSH": true, "RPUSH": true, "LPOP": true, "RPOP": true,
	"LREM": true, "LINDEX": true, "LSET": true,
	"HSET": true, "HGET": true, "HEXISTS": true, "HDEL": true, "HGETALL": true,
	"HKEYS": true, "HVALS": true, "HLEN": true, "HMSET": true,
}

func (p *Proxy) execute(args []string) (reply []byte, quit bool) {
	name := strings.ToUpper(args[0])
	switch {
	case name == "PING":
		if len(args) > 1 {
			return resp.Bulk(args[1]), false
		}
		return resp.Simple("PONG"), false
	case name == "ECHO" && len(args) == 2:
		return resp.Bulk(args[1]), false
	case name == "QUIT":
		return resp.Simple("OK"), true
	case name == "COMMAND" || name == "CONFIG":
		return []byte("*0\r\n"), false
	case name == "INFO":
		return resp.Bulk(p.info()), false
	case singleKey[name]:
		if len(args) < 2 {
			return resp.Error("ERR wrong number of arguments for '" + strings.ToLower(name) + "' command"), false
		}
		return p.forward(args[1], args), false
	case name == "RENAME":
		if len(args) != 3 {
			return resp.Error("ERR wrong number of arguments for 'rename' command"), false
		}
		a, b := p.ring.Lookup(args[1], p.isAlive), p.ring.Lookup(args[2], p.isAlive)
		if a != b {
			// Moving a value between nodes is not atomic, so refuse, the same
			// way Redis Cluster does for keys in different slots.
			return resp.Error("CROSSSLOT keys are on different nodes"), false
		}
		return p.forward(args[1], args), false
	case name == "DEL" || name == "UNLINK" || name == "EXISTS":
		return p.multiKeySum(name, args[1:]), false
	case name == "DBSIZE":
		return p.fanOutSum(args), false
	case name == "KEYS":
		return p.fanOutKeys(args), false
	case name == "FLUSHALL":
		return p.fanOutOK(args), false
	}
	return resp.Error("ERR unknown or unsupported command '" + args[0] + "'"), false
}

// forward sends a command to the node owning key. If the node cannot even be
// dialled, it is marked down at once and the command is retried on the next
// node; since nothing was sent, this is safe for any command.
func (p *Proxy) forward(key string, args []string) []byte {
	cmd := resp.Command(args...)
	for attempt := 0; attempt < 2; attempt++ {
		addr := p.ring.Lookup(key, p.isAlive)
		if addr == "" {
			return resp.Error("CLUSTERDOWN no cache nodes available")
		}
		v, err := p.backends[addr].Do(cmd)
		if err == nil {
			return v.Raw
		}
		if errors.Is(err, errNotSent) {
			p.markDown(p.backends[addr], "dial failed")
			continue
		}
		return resp.Error("ERR backend " + addr + ": " + err.Error())
	}
	return resp.Error("CLUSTERDOWN no reachable cache node")
}

// multiKeySum splits DEL/EXISTS keys by node and adds the integer replies.
func (p *Proxy) multiKeySum(name string, keys []string) []byte {
	if len(keys) == 0 {
		return resp.Error("ERR wrong number of arguments for '" + strings.ToLower(name) + "' command")
	}
	groups := map[string][]string{}
	for _, k := range keys {
		addr := p.ring.Lookup(k, p.isAlive)
		if addr == "" {
			return resp.Error("CLUSTERDOWN no cache nodes available")
		}
		groups[addr] = append(groups[addr], k)
	}
	var total int64
	for addr, ks := range groups {
		v, err := p.backends[addr].Do(resp.Command(append([]string{name}, ks...)...))
		if err != nil {
			return resp.Error("ERR backend " + addr + ": " + err.Error())
		}
		if v.Type == '-' {
			return v.Raw
		}
		total += v.Int
	}
	return resp.Integer(total)
}

type result struct {
	addr string
	v    resp.Value
	err  error
}

// fanOut runs a command on every live node in parallel.
func (p *Proxy) fanOut(args []string) []result {
	cmd := resp.Command(args...)
	var live []*Backend
	for _, b := range p.order {
		if b.Alive() {
			live = append(live, b)
		}
	}
	out := make([]result, len(live))
	var wg sync.WaitGroup
	for i, b := range live {
		wg.Add(1)
		go func(i int, b *Backend) {
			defer wg.Done()
			v, err := b.Do(cmd)
			out[i] = result{b.Addr, v, err}
		}(i, b)
	}
	wg.Wait()
	return out
}

func firstError(rs []result) []byte {
	if len(rs) == 0 {
		return resp.Error("CLUSTERDOWN no cache nodes available")
	}
	for _, r := range rs {
		if r.err != nil {
			return resp.Error("ERR backend " + r.addr + ": " + r.err.Error())
		}
		if r.v.Type == '-' {
			return r.v.Raw
		}
	}
	return nil
}

func (p *Proxy) fanOutSum(args []string) []byte {
	rs := p.fanOut(args)
	if e := firstError(rs); e != nil {
		return e
	}
	var total int64
	for _, r := range rs {
		total += r.v.Int
	}
	return resp.Integer(total)
}

func (p *Proxy) fanOutKeys(args []string) []byte {
	rs := p.fanOut(args)
	if e := firstError(rs); e != nil {
		return e
	}
	var keys []string
	for _, r := range rs {
		for _, item := range r.v.Array {
			keys = append(keys, item.Str)
		}
	}
	sort.Strings(keys)
	return resp.BulkArray(keys)
}

func (p *Proxy) fanOutOK(args []string) []byte {
	if e := firstError(p.fanOut(args)); e != nil {
		return e
	}
	return resp.Simple("OK")
}

func (p *Proxy) info() string {
	var b strings.Builder
	b.WriteString("# Proxy\r\n")
	fmt.Fprintf(&b, "virtual_nodes:%d\r\nclients:%d\r\n", p.cfg.VirtualNodes, p.metrics.clients.Load())
	b.WriteString("# Nodes\r\n")
	for i, be := range p.order {
		state := "up"
		if !be.Alive() {
			state = "down"
		}
		fmt.Fprintf(&b, "node%d:addr=%s,state=%s,requests=%d,errors=%d\r\n",
			i, be.Addr, state, be.requests.Load(), be.errorsCount.Load())
	}
	return b.String()
}

// ---- health checking ----

func (p *Proxy) healthLoop(ctx context.Context) {
	t := time.NewTicker(p.cfg.HealthInterval)
	defer t.Stop()
	p.checkAll()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			p.checkAll()
		}
	}
}

func (p *Proxy) checkAll() {
	var wg sync.WaitGroup
	for _, b := range p.order {
		wg.Add(1)
		go func(b *Backend) {
			defer wg.Done()
			p.check(b)
		}(b)
	}
	wg.Wait()
}

func (p *Proxy) check(b *Backend) {
	conn, err := net.DialTimeout("tcp", b.Addr, p.cfg.DialTimeout)
	ok := false
	if err == nil {
		conn.SetDeadline(time.Now().Add(p.cfg.DialTimeout))
		if _, err = conn.Write(resp.Command("PING")); err == nil {
			v, rerr := resp.ReadValue(bufio.NewReader(conn))
			ok = rerr == nil && v.Type == '+' && v.Str == "PONG"
		}
		conn.Close()
	}
	if ok {
		b.failures.Store(0)
		if !b.alive.Swap(true) {
			p.log.Info("node up", "node", b.Addr)
		}
		return
	}
	// Require several failures in a row so one slow check does not cause
	// every key on that node to move.
	if int(b.failures.Add(1)) >= p.cfg.FailThreshold {
		p.markDown(b, "health check failed")
	}
}

func (p *Proxy) markDown(b *Backend, reason string) {
	if b.alive.Swap(false) {
		p.log.Warn("node down, keys rerouted to next node on ring", "node", b.Addr, "reason", reason)
		b.closeIdle()
	}
}
