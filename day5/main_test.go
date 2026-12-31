package main

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"
)

func engine(t *testing.T, shards uint32, lateness int64) *Engine {
	t.Helper()
	e, err := NewEngine(Config{Shards: shards, AllowedLateness: lateness})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func addEvent(t *testing.T, e *Engine, event Event, want string) {
	t.Helper()
	if got, err := e.Add(event); err != nil || got != want {
		t.Fatalf("Add(%+v) = %q, %v; want %q", event, got, err, want)
	}
}

func TestShardInvarianceAndStableIdentity(t *testing.T) {
	for _, shards := range []uint32{1, 16, 32} {
		t.Run(fmt.Sprint(shards), func(t *testing.T) {
			e := engine(t, shards, 120)
			for i := 0; i < 1000; i++ {
				service := "checkout"
				if i >= 900 {
					service = "payments"
				}
				event := Event{fmt.Sprint(i), service, int64(i % 60), 1}
				addEvent(t, e, event, "accepted")
				addEvent(t, e, event, "duplicate")
			}
			want := map[OutputKey]int64{{"checkout", 0}: 900, {"payments", 0}: 100}
			if !reflect.DeepEqual(e.Merge(), want) || e.Stats != (Stats{1000, 1000, 0}) {
				t.Fatalf("aggregate=%v stats=%+v", e.Merge(), e.Stats)
			}
			if len(e.partials) != int(shards)*2 {
				t.Fatalf("occupied keys=%d, want %d", len(e.partials), shards*2)
			}
		})
	}
}

func TestWatermarkAndExpiryBoundaries(t *testing.T) {
	for _, tc := range []struct {
		wm, lateness int64
		want         string
	}{
		{59, 120, "accepted"}, {60, 120, "accepted"}, {179, 120, "accepted"}, {180, 120, "expired"},
		{59, 0, "accepted"}, {60, 0, "expired"},
	} {
		e := engine(t, 16, tc.lateness)
		if err := e.AdvanceWatermark(tc.wm); err != nil {
			t.Fatal(err)
		}
		addEvent(t, e, Event{"a", "checkout", 30, 25}, tc.want)
	}
	e := engine(t, 16, 120)
	addEvent(t, e, Event{"a", "checkout", 59, 1}, "accepted")
	addEvent(t, e, Event{"b", "checkout", 60, 2}, "accepted")
	if err := e.AdvanceWatermark(180); err != nil {
		t.Fatal(err)
	}
	if err := e.AdvanceWatermark(180); err != nil {
		t.Fatal(err)
	}
	if err := e.AdvanceWatermark(179); err == nil {
		t.Fatal("backward watermark accepted")
	}
	if err := e.AdvanceWatermark(-1); err == nil {
		t.Fatal("negative watermark accepted")
	}
	addEvent(t, e, Event{"a", "checkout", 59, 1}, "expired")
	addEvent(t, e, Event{"c", "checkout", 60, 4}, "accepted")
	if e.Merge()[OutputKey{"checkout", 60}] != 6 || len(e.seen) != 3 {
		t.Fatal("window boundary or retained state changed")
	}
}

func TestValidationIsAtomic(t *testing.T) {
	for _, config := range []Config{{}, {Shards: 1, AllowedLateness: -1}} {
		if _, err := NewEngine(config); err == nil {
			t.Fatal("invalid config accepted")
		}
	}
	e := engine(t, 16, 120)
	for _, event := range []Event{
		{"", "checkout", 0, 1}, {"a", " ", 0, 1}, {"a", "checkout", -1, 1}, {"a", "checkout", 0, -1},
		{"a", "checkout", math.MaxInt64, 1},
	} {
		if _, err := e.Add(event); err == nil {
			t.Fatalf("accepted %+v", event)
		}
	}
	if len(e.seen) != 0 || len(e.partials) != 0 || e.Stats != (Stats{}) {
		t.Fatal("invalid event mutated state")
	}
	addEvent(t, e, Event{"max", "checkout", 0, math.MaxInt64}, "accepted")
	if _, err := e.Add(Event{"overflow", "checkout", 0, 1}); err == nil {
		t.Fatal("overflow accepted")
	}
	// A rejected ID remains available for a valid retry in a different window.
	addEvent(t, e, Event{"overflow", "checkout", 60, 0}, "accepted")
	if _, err := e.Add(Event{"max", "payments", 0, 1}); err == nil {
		t.Fatal("conflicting ID reuse accepted")
	}
	if e.Merge()[OutputKey{"checkout", 0}] != math.MaxInt64 || e.Stats.Accepted != 2 {
		t.Fatal("failed write mutated state")
	}
	large := engine(t, 1, math.MaxInt64)
	if _, err := large.Add(Event{"x", "checkout", 0, 1}); err == nil {
		t.Fatal("expiry overflow accepted")
	}
}

func TestCorrectionsAndSinkReplay(t *testing.T) {
	e := engine(t, 16, 120)
	key := OutputKey{"checkout", 0}
	if _, err := e.Snapshot(key); err == nil {
		t.Fatal("unknown output snapshot accepted")
	}
	addEvent(t, e, Event{"first", "checkout", 5, 600}, "accepted")
	if err := e.AdvanceWatermark(60); err != nil {
		t.Fatal(err)
	}
	first, err := e.Snapshot(key)
	if err != nil {
		t.Fatal(err)
	}
	addEvent(t, e, Event{"late", "checkout", 30, 50}, "accepted")
	second, err := e.Snapshot(key)
	if err != nil {
		t.Fatal(err)
	}
	sink := make(Sink)
	for _, tc := range []struct {
		result Result
		status string
	}{{second, "stored"}, {first, "stale"}, {second, "duplicate"}} {
		if status, err := sink.Write(key, tc.result); err != nil || status != tc.status {
			t.Fatalf("write=%s %v", status, err)
		}
	}
	if sink[key] != (Result{2, 650}) {
		t.Fatalf("stored=%+v", sink[key])
	}
	if _, err := sink.Write(key, Result{2, 999}); err == nil {
		t.Fatal("conflicting revision accepted")
	}
	for _, result := range []Result{{0, 1}, {3, -1}} {
		if _, err := sink.Write(key, result); err == nil {
			t.Fatal("invalid result accepted")
		}
	}
	if _, err := Sink(nil).Write(key, second); err == nil {
		t.Fatal("nil sink accepted")
	}
	if _, err := sink.Write(OutputKey{"checkout", 1}, second); err == nil {
		t.Fatal("unaligned key accepted")
	}
	if sink[key] != second {
		t.Fatal("rejected revision mutated sink")
	}
	e.revisions[key] = math.MaxInt64
	if _, err := e.Snapshot(key); err == nil {
		t.Fatal("revision overflow accepted")
	}
}

func TestCLIExperiments(t *testing.T) {
	for _, tc := range []struct {
		name string
		want []string
	}{
		{"baseline", []string{"Accepted: 100001", "Duplicates: 10000", "Expired: 1", "checkout [0,60) = 90025", "payments [0,60) = 10000", "revision=2 count=90025"}},
		{"duplicate-disabled", []string{"Accepted: 110001", "Duplicates: 0", "checkout [0,60) = 99025", "payments [0,60) = 11000"}},
		{"retry-new-id", []string{"Accepted: 110001", "Duplicates: 0", "checkout [0,60) = 99025"}},
		{"unsafe-sink", []string{"revision=1 count=90000", "checkout [0,60) = 90025"}},
		{"zero-lateness", []string{"Accepted: 100000", "Expired: 2", "revision=2 count=90000"}},
		{"panes", []string{"pane sum: 700", "Latest shard totals: 400"}},
		{"planning", []string{"Backlog: 36000000", "12.0 min", "160000/sec", "estimate: 12", "1.92 GB", "$292.00/day", "$33.80 per billion"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			if err := run([]string{"-experiment=" + tc.name}, &output); err != nil {
				t.Fatal(err)
			}
			for _, want := range tc.want {
				if !strings.Contains(output.String(), want) {
					t.Fatalf("missing %q in %s", want, output.String())
				}
			}
		})
	}
	var output bytes.Buffer
	if err := run([]string{"-shards=1", "-debug"}, &output); err != nil || !strings.Contains(output.String(), "PARTIAL checkout window=0 shard=0 count=90025") {
		t.Fatalf("debug: %v %s", err, output.String())
	}
	for _, args := range [][]string{{"-experiment=bad"}, {"-shards=0"}, {"-shards=4294967296"}, {"-allowed-lateness=-1"}, {"extra"}, {"-bad"}} {
		if err := run(args, io.Discard); err == nil {
			t.Fatalf("accepted CLI %v", args)
		}
	}
}

func TestRecovery(t *testing.T) {
	for _, tc := range []struct{ input, degraded, seconds, recovery, backlog, drain float64 }{
		{100000, 60000, 900, 150000, 36e6, 720}, {100000, 60000, 900, 160000, 36e6, 600},
		{100000, 60000, 900, 100000, 36e6, math.Inf(1)}, {100000, 60000, 900, 90000, 36e6, math.Inf(1)},
		{100000, 150000, 900, 100000, 0, 0},
	} {
		backlog, drain, err := Recovery(tc.input, tc.degraded, tc.seconds, tc.recovery)
		if err != nil || backlog != tc.backlog || drain != tc.drain {
			t.Fatalf("got %v %v %v", backlog, drain, err)
		}
	}
	for _, value := range []float64{-1, math.NaN(), math.Inf(1)} {
		if _, _, err := Recovery(value, 0, 1, 2); err == nil {
			t.Fatal("invalid rate accepted")
		}
	}
	if _, _, err := Recovery(math.MaxFloat64, 0, 2, 0); err == nil {
		t.Fatal("backlog overflow accepted")
	}
}
