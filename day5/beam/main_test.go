package main

import (
	"context"
	"fmt"
	"math"
	"os"
	"testing"

	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/window"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/testing/passert"
)

func TestMain(m *testing.M) {
	beam.Init()
	os.Exit(m.Run())
}

func assertResults(t *testing.T, metrics []Metric, shards uint32, want ...any) {
	t.Helper()
	p, s := beam.NewPipelineWithRoot()
	results := aggregate(s, beam.CreateList(s, metrics), shards)
	formatted := beam.ParDo(s, formatResult, results)
	global := beam.WindowInto(s, window.NewGlobalWindows(), formatted)
	passert.Equals(s, global, want...)
	if _, err := beam.Run(context.Background(), "direct", p); err != nil {
		t.Fatal(err)
	}
}

func TestTwoStageWindowsAndShardInvariance(t *testing.T) {
	for _, shards := range []uint32{1, 16, 32} {
		t.Run(fmt.Sprint(shards), func(t *testing.T) {
			assertResults(t, sampleMetrics(), shards,
				"checkout [0,60) count=650", "payments [0,60) count=100", "checkout [60,120) count=7")
		})
	}
}

func TestSkewAndExactBoundaries(t *testing.T) {
	var metrics []Metric
	for i := 0; i < 1000; i++ {
		service := "checkout"
		if i >= 900 {
			service = "payments"
		}
		metrics = append(metrics, Metric{fmt.Sprint(i), service, 59, 1})
	}
	metrics = append(metrics, Metric{"next", "checkout", 60, 4})
	assertResults(t, metrics, 16, "checkout [0,60) count=900", "payments [0,60) count=100", "checkout [60,120) count=4")
}

func TestDeterministicRoutingDoesNotDeduplicate(t *testing.T) {
	m := Metric{"same", "checkout", 0, 25}
	assertResults(t, []Metric{m, m}, 16, "checkout [0,60) count=50")
	fn := &assignShardFn{16}
	a, _, _ := fn.ProcessElement(m)
	b, _, _ := fn.ProcessElement(m)
	if a != b {
		t.Fatal("a retry changed shard")
	}
}

func TestInvalidInputAndOverflowFailGraph(t *testing.T) {
	for _, tc := range []struct {
		name   string
		data   []Metric
		shards uint32
	}{
		{"zero-shards", sampleMetrics(), 0},
		{"empty-id", []Metric{{"", "checkout", 0, 1}}, 16},
		{"negative-count", []Metric{{"x", "checkout", 0, -1}}, 16},
		{"timestamp-overflow", []Metric{{"x", "checkout", math.MaxInt64, 1}}, 16},
		{"sum-overflow", []Metric{{"x", "checkout", 0, math.MaxInt64}, {"y", "checkout", 0, 1}}, 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, s := beam.NewPipelineWithRoot()
			beam.ParDo0(s, printResult, aggregate(s, beam.CreateList(s, tc.data), tc.shards))
			if _, err := beam.Run(context.Background(), "direct", p); err == nil {
				t.Fatal("invalid graph input succeeded")
			}
		})
	}
}
