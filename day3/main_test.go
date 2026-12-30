package main

import (
	"bytes"
	"io"
	"log/slog"
	"math"
	"reflect"
	"strings"
	"testing"
)

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestExpectedAggregatesAndPartitions(t *testing.T) {
	events := sampleMetrics()
	want, err := aggregate(events, 1, false, false, quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	for _, shards := range []int{2, 3} {
		got, err := aggregate(events, shards, false, false, quietLogger())
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("shards=%d: got %v, %v; want %v", shards, got, err, want)
		}
	}
	if len(want) != 2 || want[Key{Service: "checkout", Region: "us-east1", Status: 200}].Count != 200 {
		t.Fatalf("unexpected groups: %v", want)
	}
	var total Accumulator
	for _, value := range want {
		total = merge(total, value)
	}
	if total.Count != 210 || total.LatencySum != 39000 || total.Buckets != [5]int64{80, 72, 41, 17, 0} {
		t.Fatalf("unexpected aggregate: %+v", total)
	}
	if math.Abs(average(total)-185.71428571428572) > 1e-9 || math.Abs(quantile(total, .99)-938.2352941176471) > 1e-9 {
		t.Fatalf("avg=%v p99=%v", average(total), quantile(total, .99))
	}
	if got := cumulativeBuckets(total); got != [5]int64{80, 152, 193, 210, 210} {
		t.Fatalf("cumulative buckets=%v", got)
	}
}

func TestMergeAlgebraAndWeightedAverage(t *testing.T) {
	a := Accumulator{Count: 900, LatencySum: 90000, Buckets: [5]int64{900}}
	b := Accumulator{Count: 100, LatencySum: 50000, Buckets: [5]int64{0, 0, 100}}
	c := Accumulator{Count: 10, LatencySum: 1000, Buckets: [5]int64{10}}
	if merge(merge(a, b), c) != merge(a, merge(b, c)) || merge(a, b) != merge(b, a) || merge(a, Accumulator{}) != a {
		t.Fatal("merge must be associative and commutative, with an empty identity for these exact inputs")
	}
	if merge(a, a) == a {
		t.Fatal("addition is not idempotent")
	}
	if average(merge(a, b)) != 140 || (average(a)+average(b))/2 != 300 {
		t.Fatal("global average must weight by request count")
	}
}

func TestRejectedInputs(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Metric)
	}{
		{"schema", func(m *Metric) { m.Bounds[1] = 250 }},
		{"cumulative", func(m *Metric) { m.Temporality = "cumulative" }},
		{"negative bucket", func(m *Metric) { m.Buckets[0] = -1 }},
		{"count mismatch", func(m *Metric) { m.Count++ }},
		{"negative sum", func(m *Metric) { m.LatencySum = -1 }},
		{"NaN sum", func(m *Metric) { m.LatencySum = math.NaN() }},
		{"infinite sum", func(m *Metric) { m.LatencySum = math.Inf(1) }},
		{"missing source", func(m *Metric) { m.Pod = "" }},
		{"status", func(m *Metric) { m.Status = 600 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events := sampleMetrics()
			tc.edit(&events[1])
			got, err := aggregate(events, 2, false, false, quietLogger())
			if err == nil || got != nil {
				t.Fatalf("expected rejection without publishing a partial aggregate: %v, %v", got, err)
			}
		})
	}
}

func TestQuantileLimits(t *testing.T) {
	a := Accumulator{Count: 200, Buckets: [5]int64{80, 70, 35, 12, 3}}
	if !math.IsNaN(quantile(a, .99)) {
		t.Fatal("p99 in the unbounded final bucket must remain unknown")
	}
	for _, q := range []float64{0, -1, 1.1, math.NaN(), math.Inf(1)} {
		if !math.IsNaN(quantile(a, q)) {
			t.Fatalf("accepted invalid quantile %v", q)
		}
	}
	if !math.IsNaN(average(Accumulator{})) || !math.IsNaN(quantile(Accumulator{}, .99)) {
		t.Fatal("empty data has no mean or quantile")
	}
	if got := quantile(Accumulator{Count: 2, Buckets: [5]int64{0, 2}}, 1); got != 200 {
		t.Fatalf("quantile at finite bucket boundary=%v", got)
	}
}

func TestExperimentsAndDebugOutput(t *testing.T) {
	for _, tc := range []struct{ experiment, want string }{
		{"baseline", "Global p99: 938.24ms"},
		{"duplicate", "Total requests: 310"},
		{"by-pod", "Output groups: 3"},
		{"drop-status", "Error rate: unavailable"},
		{"unbounded-p99", "Global p99: NaNms"},
	} {
		t.Run(tc.experiment, func(t *testing.T) {
			var output, logs bytes.Buffer
			if err := run([]string{"-experiment=" + tc.experiment, "-shards=2", "-debug"}, &output, &logs); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(output.String(), tc.want) || !strings.Contains(logs.String(), "pod=pod-a") || !strings.Contains(logs.String(), "partial merged") {
				t.Fatalf("output=%s logs=%s", output.String(), logs.String())
			}
		})
	}
	for _, args := range [][]string{{"-experiment=schema"}, {"-experiment=cumulative"}, {"-experiment=unknown"}, {"-shards=0"}, {"-shards=4"}, {"unexpected"}} {
		if err := run(args, io.Discard, io.Discard); err == nil {
			t.Fatalf("expected error for %v", args)
		}
	}
	var logs bytes.Buffer
	if err := run(nil, io.Discard, &logs); err != nil || logs.Len() != 0 {
		t.Fatalf("debug should be off by default: %v %s", err, logs.String())
	}
}
