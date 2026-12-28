package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestCompletedOperations(t *testing.T) {
	for _, tc := range []struct {
		name            string
		percent, status int
		code            codes.Code
	}{
		{"success", 0, 200, codes.Unset}, {"failure", 100, 500, codes.Error},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			defer mp.Shutdown(ctx)
			recorder := tracetest.NewSpanRecorder()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			defer tp.Shutdown(ctx)
			if err := generate(ctx, mp.Meter("test"), tp.Tracer("test"), 3, 0, 0, tc.percent); err != nil {
				t.Fatal(err)
			}
			var data metricdata.ResourceMetrics
			if err := reader.Collect(ctx, &data); err != nil {
				t.Fatal(err)
			}
			metrics := data.ScopeMetrics[0].Metrics
			if len(metrics) != 2 {
				t.Fatalf("metrics=%d, want 2", len(metrics))
			}
			for _, m := range metrics {
				switch m.Name {
				case "lab.requests":
					sum, ok := m.Data.(metricdata.Sum[int64])
					if !ok {
						t.Fatalf("counter type: %T", m.Data)
					}
					if !sum.IsMonotonic || sum.Temporality != metricdata.CumulativeTemporality || len(sum.DataPoints) != 1 || sum.DataPoints[0].Value != 3 {
						t.Fatalf("unexpected counter: %+v", sum)
					}
					checkStatus(t, sum.DataPoints[0].Attributes, tc.status)
				case "lab.request.duration":
					h, ok := m.Data.(metricdata.Histogram[float64])
					if !ok {
						t.Fatalf("histogram type: %T", m.Data)
					}
					if m.Unit != "s" || len(h.DataPoints) != 1 || h.DataPoints[0].Count != 3 {
						t.Fatalf("unexpected histogram: %+v", m)
					}
					point := h.DataPoints[0]
					checkStatus(t, point.Attributes, tc.status)
					want := []float64{0.05, 0.1, 0.25, 0.5, 1, 2}
					if len(point.Bounds) != len(want) {
						t.Fatalf("bounds: %v", point.Bounds)
					}
					for i, bound := range want {
						if point.Bounds[i] != bound {
							t.Fatalf("bounds: %v", point.Bounds)
						}
					}
				default:
					t.Fatalf("unexpected metric: %s", m.Name)
				}
			}
			spans := recorder.Ended()
			if len(spans) != 3 {
				t.Fatalf("spans=%d, want 3", len(spans))
			}
			for _, span := range spans {
				if span.Name() != "checkout.process" || span.Status().Code != tc.code {
					t.Fatalf("unexpected span: %s %+v", span.Name(), span.Status())
				}
				checkStatus(t, attribute.NewSet(span.Attributes()...), tc.status)
			}
		})
	}
}

func checkStatus(t *testing.T, attrs attribute.Set, want int) {
	t.Helper()
	status, ok := attrs.Value("http.response.status_code")
	if !ok || status.AsInt64() != int64(want) || attrs.Len() != 1 {
		t.Fatalf("unexpected attributes: %v", attrs)
	}
}

func TestCanceledOperation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer mp.Shutdown(context.Background())
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer tp.Shutdown(context.Background())
	if err := generate(ctx, mp.Meter("test"), tp.Tracer("test"), 200, time.Second, 0, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want cancellation", err)
	}
	if len(recorder.Ended()) != 0 {
		t.Fatal("canceled run created spans")
	}
	if err := sleep(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("sleep: %v", err)
	}
}
