package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func TestAPIRecordsSuccessAndFailure(t *testing.T) {
	registry := prometheus.NewRegistry()
	fail := false
	handler := newHandler(registry, func() (time.Duration, bool) { return 0, fail }, slog.New(slog.NewTextHandler(io.Discard, nil)))
	for _, want := range []int{http.StatusOK, http.StatusInternalServerError} {
		fail = want == http.StatusInternalServerError
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api", nil))
		if response.Code != want {
			t.Fatalf("status = %d, want %d", response.Code, want)
		}
	}
	// Scrapes and unknown routes must not inflate the API request count.
	for _, path := range []string{"/metrics", "/missing", "/metrics"} {
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		switch family.GetName() {
		case "lab_http_requests_total":
			if len(family.Metric) != 2 {
				t.Fatalf("want exactly two status series, got %d", len(family.Metric))
			}
			for _, metric := range family.Metric {
				if metric.GetCounter().GetValue() != 1 {
					t.Fatalf("status %s counter = %v, want 1", metric.Label[0].GetValue(), metric.GetCounter().GetValue())
				}
			}
		case "lab_http_request_duration_seconds":
			histogram := family.Metric[0].GetHistogram()
			if histogram.GetSampleCount() != 2 {
				t.Fatalf("histogram count = %d, want 2", histogram.GetSampleCount())
			}
			if len(histogram.Bucket) != 6 || histogram.Bucket[5].GetUpperBound() != 2 {
				t.Fatal("expected six finite buckets ending at 2 seconds")
			}
		}
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "lab_http_request_duration_seconds_bucket{le=\"+Inf\"} 2") {
		t.Fatal("metrics endpoint did not expose the cumulative histogram")
	}
}

func TestConcurrentRequests(t *testing.T) {
	registry := prometheus.NewRegistry()
	handler := newHandler(registry, func() (time.Duration, bool) { return 0, false }, slog.New(slog.NewTextHandler(io.Discard, nil)))
	var workers sync.WaitGroup
	for i := 0; i < 100; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api", nil))
		}()
	}
	workers.Wait()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == "lab_http_request_duration_seconds" && family.Metric[0].GetHistogram().GetSampleCount() != 100 {
			t.Fatal("concurrent requests lost histogram observations")
		}
	}
}

func TestDebugRequestLifecycle(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			handler := newHandler(prometheus.NewRegistry(), func() (time.Duration, bool) { return 0, fail }, logger)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api", nil))
			if response.Header().Get("X-Lab-Request-ID") != "1" {
				t.Fatal("response must identify its request in the debug logs")
			}
			wantStatus := http.StatusOK
			if fail {
				wantStatus = http.StatusInternalServerError
			}
			decoder := json.NewDecoder(&logs)
			for _, message := range []string{"api request started", "synthetic work planned", "api request completed"} {
				var event map[string]any
				if err := decoder.Decode(&event); err != nil {
					t.Fatal(err)
				}
				if event["msg"] != message || event["request_id"] != float64(1) {
					t.Fatalf("unexpected debug event: %v", event)
				}
				if message == "synthetic work planned" && event["will_fail"] != fail {
					t.Fatalf("wrong simulated outcome: %v", event)
				}
				if message == "api request completed" && (event["status"] != float64(wantStatus) || event["counter_increment"] != float64(1) || event["histogram_observations"] != float64(1)) {
					t.Fatalf("wrong completed request: %v", event)
				}
			}
			if decoder.Decode(new(any)) != io.EOF {
				t.Fatal("unexpected extra request log")
			}
		})
	}
}

func TestDebugDisabledByDefault(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	handler := newHandler(prometheus.NewRegistry(), func() (time.Duration, bool) { return 0, false }, logger)
	for _, path := range []string{"/api", "/metrics"} {
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}
	if logs.Len() != 0 {
		t.Fatalf("debug logs should be disabled: %s", logs.String())
	}
}
