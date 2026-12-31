package main

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/window"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/testing/passert"
)

func TestMain(m *testing.M) {
	beam.Init()
	os.Exit(m.Run())
}

func assertWindowedResults(t *testing.T, metrics []Metric, kind string, want ...any) {
	t.Helper()
	p, s := beam.NewPipelineWithRoot()
	input := beam.CreateList(s, metrics)
	formatted := beam.ParDo(s, formatResult, aggregate(s, input, kind))
	// Preserve window identity in the text before rewindowing assertions globally.
	// Otherwise expected global-window values would not match fixed-window values.
	global := beam.WindowInto(s, window.NewGlobalWindows(), formatted)
	passert.Equals(s, global, want...)
	if _, err := beam.Run(context.Background(), "direct", p); err != nil {
		t.Fatal(err)
	}
}

func TestLessonPipelineFromPayloads(t *testing.T) {
	p, s := beam.NewPipelineWithRoot()
	raw := beam.CreateList(s, samplePayloads())
	metrics := beam.ParDo(s, decodeMetric, raw)
	formatted := beam.ParDo(s, formatResult, aggregate(s, metrics, "fixed"))
	global := beam.WindowInto(s, window.NewGlobalWindows(), formatted)
	passert.Equals(s, global,
		"checkout [0,10) count=325", "checkout [10,20) count=50",
		"payments [0,10) count=300", "payments [10,20) count=100")
	if _, err := beam.Run(context.Background(), "direct", p); err != nil {
		t.Fatal(err)
	}
}

func TestExactBoundariesAndDuplicateContribution(t *testing.T) {
	assertWindowedResults(t, []Metric{
		{"checkout", 0, 1}, {"checkout", 9, 2}, {"checkout", 10, 4}, {"checkout", 20, 8}, {"checkout", 20, 8},
	}, "fixed", "checkout [0,10) count=3", "checkout [10,20) count=4", "checkout [20,30) count=16")
}

func TestSlidingWindowMembership(t *testing.T) {
	assertWindowedResults(t, []Metric{{"checkout", 7, 10}}, "sliding",
		"checkout [0,10) count=10", "checkout [5,15) count=10")
}

func TestOverflowFailsPipeline(t *testing.T) {
	p, s := beam.NewPipelineWithRoot()
	input := beam.CreateList(s, []Metric{{"checkout", 2, math.MaxInt64}, {"checkout", 3, 1}})
	beam.ParDo0(s, printResult, aggregate(s, input, "fixed"))
	if _, err := beam.Run(context.Background(), "direct", p); err == nil {
		t.Fatal("overflowing aggregate must fail instead of wrapping")
	}
}

func TestPayloadValidation(t *testing.T) {
	for _, payload := range []string{
		`not JSON`, `null`, `{}`, `{"service":"checkout","seconds":2}`,
		`{"service":"","seconds":2,"count":1}`, `{"service":"checkout","seconds":2,"count":-1}`,
		`{"service":"checkout","seconds":2,"count":1,"unknown":true}`,
		`{"service":"checkout","seconds":2,"count":1} {}`,
		`{"service":"checkout","seconds":9223372036854775807,"count":1}`,
	} {
		if _, err := decodeMetric([]byte(payload)); err == nil {
			t.Fatalf("accepted invalid payload %s", payload)
		}
	}
	if got, err := decodeMetric([]byte(`{"service":"checkout","seconds":0,"count":0}`)); err != nil || got.Seconds != 0 {
		t.Fatalf("zero fields are valid: %+v %v", got, err)
	}
	if _, _, err := assignTimestamp(Metric{"checkout", math.MinInt64, 1}); err == nil {
		t.Fatal("overflowing timestamp accepted")
	}
}

func TestMalformedPayloadFailsPipeline(t *testing.T) {
	p, s := beam.NewPipelineWithRoot()
	raw := beam.CreateList(s, [][]byte{[]byte(`{"service":"checkout"}`)})
	metrics := beam.ParDo(s, decodeMetric, raw)
	beam.ParDo0(s, printResult, aggregate(s, metrics, "fixed"))
	if _, err := beam.Run(context.Background(), "direct", p); err == nil {
		t.Fatal("malformed source payload must fail rather than silently count")
	}
}

func TestTriggerPolicyGraphOnly(t *testing.T) {
	p, s := beam.NewPipelineWithRoot()
	input := beam.CreateList(s, []Metric{{"checkout", 2, 1}})
	timestamped := beam.ParDo(s, assignTimestamp, input)
	configured := policyExample(s, timestamped)
	keyed := beam.ParDo(s, toKV, configured)
	beam.ParDo0(s, printResult, beam.CombinePerKey(s, add, keyed))
	edges, _, err := p.Build()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, edge := range edges {
		for _, output := range edge.Output {
			strategy := output.To.WindowingStrategy()
			if strategy.Fn.Size == time.Minute {
				found = true
				if strategy.AllowedLateness != 120000 || strategy.AccumulationMode != window.Accumulating {
					t.Fatalf("wrong strategy: %+v", strategy)
				}
			}
		}
	}
	if !found {
		t.Fatal("configured policy missing from graph")
	}
	// Deliberately do not Run: this checks API/graph construction, not live firings.
}

func TestLocalJSONLInput(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "events.jsonl")
	if err := os.WriteFile(filename, []byte("\n{\"service\":\"checkout\",\"seconds\":2,\"count\":3}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	payloads, err := readPayloads(filename)
	if err != nil || len(payloads) != 1 {
		t.Fatalf("payloads=%q error=%v", payloads, err)
	}
	if _, err := readPayloads(filename + ".missing"); err == nil {
		t.Fatal("missing source file accepted")
	}
}
