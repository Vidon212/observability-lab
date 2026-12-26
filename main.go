package main

import (
	"log"
	"math/rand"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// newHandler uses its own registry so tests and multiple app instances stay isolated.
// simulate returns true for a synthetic failure, after simulating work.
func newHandler(registry *prometheus.Registry, simulate func() bool) http.Handler {
	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "lab_http_requests_total",
		Help: "Total completed API requests by HTTP status.",
	}, []string{"status"})
	latency := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "lab_http_request_duration_seconds",
		Help:    "API handler duration in seconds, including synthetic work.",
		Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2},
	})
	registry.MustRegister(requests, latency)
	// Expose both statuses before the first request, including an initial zero.
	requests.WithLabelValues("200")
	requests.WithLabelValues("500")

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/api", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		defer func() { latency.Observe(time.Since(start).Seconds()) }()

		if simulate() {
			requests.WithLabelValues("500").Inc()
			http.Error(w, "Synthetic failure", http.StatusInternalServerError)
			return
		}
		requests.WithLabelValues("200").Inc()
		_, _ = w.Write([]byte("OK\n"))
	})
	return mux
}

func main() {
	registry := prometheus.NewRegistry()
	registry.MustRegister(prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))
	handler := newHandler(registry, func() bool {
		time.Sleep(time.Duration(rand.Intn(500)) * time.Millisecond)
		return rand.Intn(100) < 5
	})
	server := &http.Server{
		Addr:              ":8080",
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Println("API: http://localhost:8080/api | metrics: http://localhost:8080/metrics")
	log.Fatal(server.ListenAndServe())
}
