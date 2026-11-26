package proxy

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"
)

// TestEndToEndWithRealServers runs three C++ cache servers behind the proxy.
// It needs the compiled server binary:
//
//	CACHE_SERVER_BIN=../build/my_redis_server go test ./...
func TestEndToEndWithRealServers(t *testing.T) {
	bin := os.Getenv("CACHE_SERVER_BIN")
	if bin == "" {
		t.Skip("set CACHE_SERVER_BIN to run the end-to-end test")
	}
	var addrs []string
	var procs []*exec.Cmd
	for i := 0; i < 3; i++ {
		port := freePort(t)
		cmd := exec.Command(bin, "--port", strconv.Itoa(port), "--workers", "1",
			"--save-interval", "0", "--dump", t.TempDir()+"/snap.db")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		procs = append(procs, cmd)
		addrs = append(addrs, fmt.Sprintf("127.0.0.1:%d", port))
		waitForPort(t, addrs[i])
	}
	t.Cleanup(func() {
		for _, p := range procs {
			p.Process.Kill()
			p.Wait()
		}
	})

	p, err := New(Config{Nodes: addrs, HealthInterval: 50 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { p.Serve(ctx, ln); close(done) }()
	t.Cleanup(func() { cancel(); <-done })

	c := dial(t, ln.Addr().String())
	for i := 0; i < 1000; i++ {
		c.do(t, "SET", fmt.Sprint("user:", i), "hello world "+strconv.Itoa(i))
	}
	c.do(t, "EXPIRE", "user:1", "100")
	if v := c.do(t, "TTL", "user:1"); v.Int != 100 {
		t.Errorf("TTL via proxy = %d", v.Int)
	}
	if v := c.do(t, "DBSIZE"); v.Int != 1000 {
		t.Fatalf("DBSIZE = %d, want 1000", v.Int)
	}
	for _, a := range addrs {
		direct := dial(t, a)
		if n := direct.do(t, "DBSIZE").Int; n < 250 || n > 420 {
			t.Errorf("node %s holds %d of 1000 keys", a, n)
		}
	}

	// Kill one server outright (no graceful shutdown).
	procs[2].Process.Kill()
	procs[2].Wait()
	for i := 0; i < 1000; i++ {
		k := fmt.Sprint("user:", i)
		v := c.do(t, "GET", k)
		if v.Type == '-' {
			t.Fatalf("GET %s after node kill: %q", k, v.Raw)
		}
		if p.ring.Lookup(k, nil) != addrs[2] && v.Str != "hello world "+strconv.Itoa(i) {
			t.Fatalf("key %s on a surviving node changed: %q", k, v.Raw)
		}
	}
}

func freePort(t *testing.T) int {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func waitForPort(t *testing.T, addr string) {
	for i := 0; i < 100; i++ {
		if c, err := net.Dial("tcp", addr); err == nil {
			c.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("server at %s did not start", addr)
}
