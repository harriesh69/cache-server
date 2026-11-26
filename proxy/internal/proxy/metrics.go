package proxy

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"time"
)

// Latency histogram bucket upper bounds, in seconds.
var buckets = []float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.05, 0.1, 0.5, 1}

type metrics struct {
	clients  atomic.Int64
	counts   []atomic.Uint64 // one per bucket, plus +Inf
	total    atomic.Uint64
	sumNanos atomic.Uint64
}

func newMetrics() *metrics {
	return &metrics{counts: make([]atomic.Uint64, len(buckets)+1)}
}

func (m *metrics) observe(d time.Duration) {
	s := d.Seconds()
	i := 0
	for i < len(buckets) && s > buckets[i] {
		i++
	}
	m.counts[i].Add(1)
	m.total.Add(1)
	m.sumNanos.Add(uint64(d.Nanoseconds()))
}

// Handler serves /metrics in Prometheus text format and /healthz, which
// returns 503 when no cache node is reachable (useful as a container
// healthcheck or Kubernetes readiness probe).
func (p *Proxy) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		m := p.metrics
		fmt.Fprintln(w, "# TYPE cacheproxy_client_connections gauge")
		fmt.Fprintf(w, "cacheproxy_client_connections %d\n", m.clients.Load())
		fmt.Fprintln(w, "# TYPE cacheproxy_node_up gauge")
		for _, b := range p.order {
			up := 0
			if b.Alive() {
				up = 1
			}
			fmt.Fprintf(w, "cacheproxy_node_up{node=%q} %d\n", b.Addr, up)
		}
		fmt.Fprintln(w, "# TYPE cacheproxy_backend_requests_total counter")
		for _, b := range p.order {
			fmt.Fprintf(w, "cacheproxy_backend_requests_total{node=%q} %d\n", b.Addr, b.requests.Load())
		}
		fmt.Fprintln(w, "# TYPE cacheproxy_backend_errors_total counter")
		for _, b := range p.order {
			fmt.Fprintf(w, "cacheproxy_backend_errors_total{node=%q} %d\n", b.Addr, b.errorsCount.Load())
		}
		fmt.Fprintln(w, "# TYPE cacheproxy_request_duration_seconds histogram")
		var cumulative uint64
		for i, le := range buckets {
			cumulative += m.counts[i].Load()
			fmt.Fprintf(w, "cacheproxy_request_duration_seconds_bucket{le=\"%g\"} %d\n", le, cumulative)
		}
		cumulative += m.counts[len(buckets)].Load()
		fmt.Fprintf(w, "cacheproxy_request_duration_seconds_bucket{le=\"+Inf\"} %d\n", cumulative)
		fmt.Fprintf(w, "cacheproxy_request_duration_seconds_sum %g\n", float64(m.sumNanos.Load())/1e9)
		fmt.Fprintf(w, "cacheproxy_request_duration_seconds_count %d\n", m.total.Load())
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		for _, b := range p.order {
			if b.Alive() {
				fmt.Fprintln(w, "ok")
				return
			}
		}
		http.Error(w, "no cache nodes available", http.StatusServiceUnavailable)
	})
	return mux
}
