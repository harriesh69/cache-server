// Command cacheproxy is a sharding proxy for the C++ cache server.
//
//	cacheproxy -listen :7000 -nodes 127.0.0.1:6380,127.0.0.1:6381,127.0.0.1:6382
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/harriesh69/cache-server/proxy/internal/proxy"
)

func main() {
	listen := flag.String("listen", ":7000", "address for client connections")
	nodes := flag.String("nodes", "", "comma-separated cache node addresses (host:port)")
	vnodes := flag.Int("vnodes", 512, "virtual nodes per cache node on the hash ring")
	pool := flag.Int("pool", 64, "idle connections kept per cache node")
	health := flag.Duration("health-interval", time.Second, "time between node health checks")
	failThreshold := flag.Int("fail-threshold", 2, "failed checks in a row before a node is marked down")
	metricsAddr := flag.String("metrics", ":9100", "address for /metrics and /healthz (empty to disable)")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if *nodes == "" {
		log.Error("-nodes is required")
		os.Exit(2)
	}
	var nodeList []string
	for _, n := range strings.Split(*nodes, ",") {
		if n = strings.TrimSpace(n); n != "" {
			nodeList = append(nodeList, n)
		}
	}

	p, err := proxy.New(proxy.Config{
		Nodes:          nodeList,
		VirtualNodes:   *vnodes,
		PoolSize:       *pool,
		HealthInterval: *health,
		FailThreshold:  *failThreshold,
		Logger:         log,
	})
	if err != nil {
		log.Error("config", "err", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *metricsAddr != "" {
		srv := &http.Server{Addr: *metricsAddr, Handler: p.Handler(), ReadHeaderTimeout: 5 * time.Second}
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Error("metrics server", "err", err)
			}
		}()
		go func() { <-ctx.Done(); srv.Close() }()
	}

	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Error("listen", "err", err)
		os.Exit(1)
	}
	log.Info("proxy started", "listen", *listen, "nodes", nodeList, "vnodes", *vnodes)
	if err := p.Serve(ctx, ln); err != nil {
		log.Error("serve", "err", err)
		os.Exit(1)
	}
	log.Info("proxy stopped")
}
