package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// generate records one counter increment, histogram observation, and span per
// completed synthetic operation. Only the two status codes become metric attributes.
func generate(ctx context.Context, meter metric.Meter, tracer trace.Tracer, count int, delay, pause time.Duration, errorPercent int) error {
	requests, err := meter.Int64Counter("lab.requests", metric.WithDescription("Completed synthetic checkout operations"))
	if err != nil {
		return err
	}
	latency, err := meter.Float64Histogram("lab.request.duration",
		metric.WithDescription("Synthetic checkout duration"), metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.05, 0.1, 0.25, 0.5, 1, 2))
	if err != nil {
		return err
	}
	for i := 0; i < count; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		spanCtx, span := tracer.Start(ctx, "checkout.process")
		start := time.Now()
		work := delay
		if work < 0 {
			work = time.Duration(rand.Intn(500)) * time.Millisecond
		}
		if err := sleep(ctx, work); err != nil {
			span.End()
			return err
		}
		status := 200
		if rand.Intn(100) < errorPercent {
			status = 500
			span.SetStatus(codes.Error, "synthetic failure")
		}
		attr := attribute.Int("http.response.status_code", status)
		requests.Add(spanCtx, 1, metric.WithAttributes(attr))
		latency.Record(spanCtx, time.Since(start).Seconds(), metric.WithAttributes(attr))
		span.SetAttributes(attr)
		span.End()
		log.Printf("operation=%d status=%d duration=%s", i+1, status, time.Since(start).Round(time.Millisecond))
		if i+1 < count {
			if err := sleep(ctx, pause); err != nil {
				return err
			}
		}
	}
	return nil
}

func sleep(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func run(ctx context.Context, count int, delay, pause, interval time.Duration, errorPercent int) error {
	// Exporters read OTEL_EXPORTER_OTLP_ENDPOINT (default: localhost:4317).
	// Plaintext is intentional for this local lab's private Docker network.
	res := resource.NewSchemaless(attribute.String("service.name", "checkout-lab"))
	me, err := otlpmetricgrpc.New(ctx, otlpmetricgrpc.WithInsecure())
	if err != nil {
		return err
	}
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(me, sdkmetric.WithInterval(interval))))
	// Shutdown gets a fresh context so Ctrl+C still flushes completed operations.
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := mp.Shutdown(shutdownCtx); err != nil {
			log.Printf("metric shutdown: %v", err)
		}
	}()
	te, err := otlptracegrpc.New(ctx, otlptracegrpc.WithInsecure())
	if err != nil {
		return err
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(te))
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := tp.Shutdown(shutdownCtx); err != nil {
			log.Printf("trace shutdown: %v", err)
		}
	}()
	log.Printf("checkout-lab starting: operations=%d export_interval=%s", count, interval)
	return generate(ctx, mp.Meter("checkout-lab"), tp.Tracer("checkout-lab"), count, delay, pause, errorPercent)
}

func main() {
	count := flag.Int("requests", 200, "number of synthetic operations")
	delay := flag.Duration("delay", -time.Millisecond, "work per operation: -1ms for random 0–499ms, or 0s..2s")
	pause := flag.Duration("pause", 100*time.Millisecond, "pause between operations")
	interval := flag.Duration("export-interval", 5*time.Second, "metric export interval")
	errorPercent := flag.Int("error-percent", 5, "synthetic failure percentage, 0..100")
	flag.Parse()
	if *count < 1 || (*delay < 0 && *delay != -time.Millisecond) || *delay > 2*time.Second || *pause < 0 || *interval <= 0 || *errorPercent < 0 || *errorPercent > 100 {
		fmt.Fprintln(os.Stderr, "invalid simulation settings; see -help")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *count, *delay, *pause, *interval, *errorPercent); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
