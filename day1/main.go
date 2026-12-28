package main

import (
	"flag"
	"fmt"
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// newHandler uses its own registry so tests and multiple app instances stay isolated.
// simulate chooses the work duration and whether the request should fail.
func newHandler(registry *prometheus.Registry, simulate func() (time.Duration, bool), logger *slog.Logger) http.Handler {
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

	// Request IDs connect concurrent log messages. They are never metric labels.
	var requestIDs atomic.Uint64
	mux := http.NewServeMux()
	metricsHandler := promhttp.HandlerFor(registry, promhttp.HandlerOpts{})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		logger.Debug("metrics scraped")
		metricsHandler.ServeHTTP(w, r)
	})
	mux.HandleFunc("/api", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		requestID := requestIDs.Add(1)
		w.Header().Set("X-Lab-Request-ID", fmt.Sprint(requestID))
		requestLogger := logger.With("request_id", requestID)
		requestLogger.Debug("api request started", "method", r.Method, "path", r.URL.Path)
		status := http.StatusOK
		// This runs when either response path returns: count once and observe once.
		defer func() {
			duration := time.Since(start).Seconds()
			requests.WithLabelValues(fmt.Sprint(status)).Inc()
			latency.Observe(duration)
			requestLogger.Debug("api request completed", "status", status,
				"duration_seconds", duration, "counter_increment", 1, "histogram_observations", 1)
		}()

		delay, fail := simulate()
		requestLogger.Debug("synthetic work planned", "delay_ms", delay.Milliseconds(), "will_fail", fail)
		time.Sleep(delay)
		if fail {
			status = http.StatusInternalServerError
			http.Error(w, "Synthetic failure", http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte("OK\n"))
	})
	return mux
}

func main() {
	debug := flag.Bool("debug", false, "log request steps and metric updates")
	fixedDelay := flag.Duration("delay", -time.Millisecond, "fixed work duration (0s to 2s); -1ms selects random 0–499ms")
	errorPercent := flag.Int("error-percent", 5, "percentage of synthetic failures (0 to 100)")
	flag.Parse()
	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	if (*fixedDelay < 0 && *fixedDelay != -time.Millisecond) || *fixedDelay > 2*time.Second || *errorPercent < 0 || *errorPercent > 100 {
		logger.Error("invalid simulation settings", "hint", "use -delay=-1ms or 0s..2s, and -error-percent=0..100")
		os.Exit(2)
	}

	// The registry holds in-memory collectors. Prometheus stores scraped history.
	registry := prometheus.NewRegistry()
	registry.MustRegister(prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))
	handler := newHandler(registry, func() (time.Duration, bool) {
		delay := *fixedDelay
		if delay < 0 {
			delay = time.Duration(rand.Intn(500)) * time.Millisecond
		}
		return delay, rand.Intn(100) < *errorPercent
	}, logger)
	server := &http.Server{
		Addr:              ":8080",
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	logger.Info("lab listening", "address", server.Addr, "debug", *debug,
		"delay", *fixedDelay, "error_percent", *errorPercent)
	if err := server.ListenAndServe(); err != nil {
		logger.Error("server stopped", "error", err)
		os.Exit(1)
	}
}
