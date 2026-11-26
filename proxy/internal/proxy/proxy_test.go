package proxy

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/harriesh69/cache-server/proxy/internal/resp"
)

// fakeNode is a tiny in-memory RESP server, enough to test routing without
// the C++ binary. e2e_test.go runs the same checks against the real server.
type fakeNode struct {
	ln    net.Listener
	mu    sync.Mutex
	data  map[string]string
	wg    sync.WaitGroup
	conns map[net.Conn]bool
}

func startFake(t *testing.T, addr string) *fakeNode {
	t.Helper()
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	var ln net.Listener
	var err error
	for i := 0; i < 50; i++ { // port may still be closing after a restart
		if ln, err = net.Listen("tcp", addr); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	n := &fakeNode{ln: ln, data: map[string]string{}, conns: map[net.Conn]bool{}}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			n.mu.Lock()
			n.conns[c] = true
			n.mu.Unlock()
			go n.serve(c)
		}
	}()
	return n
}

func (n *fakeNode) addr() string { return n.ln.Addr().String() }

func (n *fakeNode) stop() {
	n.ln.Close()
	n.mu.Lock()
	for c := range n.conns {
		c.Close()
	}
	n.mu.Unlock()
	n.wg.Wait()
}

func (n *fakeNode) size() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.data)
}

func (n *fakeNode) serve(c net.Conn) {
	defer c.Close()
	r, w := bufio.NewReader(c), bufio.NewWriter(c)
	for {
		args, err := resp.ReadCommand(r)
		if err != nil {
			return
		}
		n.mu.Lock()
		var out []byte
		switch strings.ToUpper(args[0]) {
		case "PING":
			out = resp.Simple("PONG")
		case "SET":
			n.data[args[1]] = args[2]
			out = resp.Simple("OK")
		case "GET":
			if v, ok := n.data[args[1]]; ok {
				out = resp.Bulk(v)
			} else {
				out = []byte("$-1\r\n")
			}
		case "DEL", "EXISTS":
			var c int64
			for _, k := range args[1:] {
				if _, ok := n.data[k]; ok {
					c++
					if strings.ToUpper(args[0]) == "DEL" {
						delete(n.data, k)
					}
				}
			}
			out = resp.Integer(c)
		case "KEYS":
			var ks []string
			for k := range n.data {
				ks = append(ks, k)
			}
			out = resp.BulkArray(ks)
		case "DBSIZE":
			out = resp.Integer(int64(len(n.data)))
		case "FLUSHALL":
			n.data = map[string]string{}
			out = resp.Simple("OK")
		default:
			out = resp.Error("ERR unknown")
		}
		n.mu.Unlock()
		w.Write(out)
		w.Flush()
	}
}

type cluster struct {
	nodes  []*fakeNode
	proxy  *Proxy
	addr   string
	cancel context.CancelFunc
	done   chan struct{}
}

func startCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{done: make(chan struct{})}
	var addrs []string
	for i := 0; i < n; i++ {
		node := startFake(t, "")
		c.nodes = append(c.nodes, node)
		addrs = append(addrs, node.addr())
	}
	p, err := New(Config{
		Nodes:          addrs,
		HealthInterval: 50 * time.Millisecond,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.proxy, c.addr, c.cancel = p, ln.Addr().String(), cancel
	go func() { p.Serve(ctx, ln); close(c.done) }()
	t.Cleanup(func() {
		cancel()
		<-c.done
		for _, node := range c.nodes {
			node.stop()
		}
	})
	return c
}

type client struct {
	c net.Conn
	r *bufio.Reader
}

func dial(t *testing.T, addr string) *client {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return &client{c, bufio.NewReader(c)}
}

func (c *client) do(t *testing.T, args ...string) resp.Value {
	t.Helper()
	c.c.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := c.c.Write(resp.Command(args...)); err != nil {
		t.Fatal(err)
	}
	v, err := resp.ReadValue(c.r)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestKeysAreShardedAndReadable(t *testing.T) {
	cl := startCluster(t, 3)
	c := dial(t, cl.addr)
	for i := 0; i < 3000; i++ {
		k := fmt.Sprintf("player:%d", i)
		if v := c.do(t, "SET", k, "score-"+k); v.Str != "OK" {
			t.Fatalf("SET %s: %q", k, v.Raw)
		}
	}
	for i := 0; i < 3000; i++ {
		k := fmt.Sprintf("player:%d", i)
		if v := c.do(t, "GET", k); v.Str != "score-"+k {
			t.Fatalf("GET %s: %q", k, v.Raw)
		}
	}
	for i, n := range cl.nodes {
		if s := n.size(); s < 800 || s > 1200 {
			t.Errorf("node %d holds %d of 3000 keys; want roughly 1000", i, s)
		}
	}
	if v := c.do(t, "DBSIZE"); v.Int != 3000 {
		t.Errorf("DBSIZE = %d, want 3000", v.Int)
	}
}

func TestMultiKeyCommandsSpanNodes(t *testing.T) {
	cl := startCluster(t, 3)
	c := dial(t, cl.addr)
	var keys []string
	for i := 0; i < 30; i++ {
		k := fmt.Sprintf("k%d", i)
		keys = append(keys, k)
		c.do(t, "SET", k, "v")
	}
	if v := c.do(t, append([]string{"EXISTS"}, append(keys, "missing")...)...); v.Int != 30 {
		t.Errorf("EXISTS = %d, want 30", v.Int)
	}
	all := c.do(t, "KEYS", "*")
	var got []string
	for _, item := range all.Array {
		got = append(got, item.Str)
	}
	sort.Strings(keys)
	if strings.Join(got, ",") != strings.Join(keys, ",") {
		t.Errorf("KEYS merged wrong: %v", got)
	}
	if v := c.do(t, append([]string{"DEL"}, keys[:10]...)...); v.Int != 10 {
		t.Errorf("DEL = %d, want 10", v.Int)
	}
	if v := c.do(t, "DBSIZE"); v.Int != 20 {
		t.Errorf("DBSIZE after DEL = %d, want 20", v.Int)
	}
}

func TestPipelinedCommands(t *testing.T) {
	cl := startCluster(t, 3)
	c := dial(t, cl.addr)
	var batch []byte
	for i := 0; i < 200; i++ {
		batch = append(batch, resp.Command("SET", fmt.Sprint("p", i), fmt.Sprint(i))...)
	}
	c.c.SetDeadline(time.Now().Add(3 * time.Second))
	c.c.Write(batch)
	for i := 0; i < 200; i++ {
		v, err := resp.ReadValue(c.r)
		if err != nil || v.Str != "OK" {
			t.Fatalf("reply %d: %q %v", i, v.Raw, err)
		}
	}
}

func TestRenameAcrossNodesIsRefused(t *testing.T) {
	cl := startCluster(t, 3)
	c := dial(t, cl.addr)
	// Find two keys owned by different nodes.
	a := "a"
	var b string
	for i := 0; ; i++ {
		b = fmt.Sprint("b", i)
		if cl.proxy.ring.Lookup(a, nil) != cl.proxy.ring.Lookup(b, nil) {
			break
		}
	}
	c.do(t, "SET", a, "v")
	if v := c.do(t, "RENAME", a, b); v.Type != '-' || !strings.HasPrefix(v.Str, "CROSSSLOT") {
		t.Fatalf("want CROSSSLOT error, got %q", v.Raw)
	}
}

func TestFailoverAndRecovery(t *testing.T) {
	cl := startCluster(t, 3)
	c := dial(t, cl.addr)
	const n = 600
	for i := 0; i < n; i++ {
		c.do(t, "SET", fmt.Sprint("key", i), "v")
	}
	dead := cl.nodes[1]
	deadAddr := dead.addr()
	owner := map[string]string{}
	for i := 0; i < n; i++ {
		k := fmt.Sprint("key", i)
		owner[k] = cl.proxy.ring.Lookup(k, nil)
	}
	dead.stop()

	// Requests keep working immediately: a failed dial marks the node down
	// and the command is retried on the next node.
	for i := 0; i < n; i++ {
		k := fmt.Sprint("key", i)
		v := c.do(t, "GET", k)
		if owner[k] == deadAddr {
			if v.Type == '-' {
				t.Fatalf("GET %s errored after failover: %q", k, v.Raw)
			}
			continue // its value was lost with the node (cache semantics)
		}
		if v.Str != "v" {
			t.Fatalf("key %s on a live node was disturbed: %q", k, v.Raw)
		}
	}
	if cl.proxy.backends[deadAddr].Alive() {
		t.Fatal("dead node still marked alive")
	}
	if v := c.do(t, "SET", "after-failure", "ok"); v.Str != "OK" {
		t.Fatalf("SET after failure: %q", v.Raw)
	}

	// Bring the node back on the same address; health checks restore it.
	cl.nodes[1] = startFake(t, deadAddr)
	deadline := time.Now().Add(2 * time.Second)
	for !cl.proxy.backends[deadAddr].Alive() {
		if time.Now().After(deadline) {
			t.Fatal("node was not marked up again")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestAllNodesDown(t *testing.T) {
	cl := startCluster(t, 2)
	for _, n := range cl.nodes {
		n.stop()
	}
	c := dial(t, cl.addr)
	if v := c.do(t, "GET", "x"); v.Type != '-' || !strings.HasPrefix(v.Str, "CLUSTERDOWN") {
		t.Fatalf("want CLUSTERDOWN, got %q", v.Raw)
	}
}
