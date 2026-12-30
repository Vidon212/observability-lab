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

func testEngine(t *testing.T, size, lateness int64, mode string) *Engine {
	t.Helper()
	e, err := newEngine(size, lateness, mode)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func addEvent(t *testing.T, e *Engine, event Event) *Pane {
	t.Helper()
	pane, dropped, err := e.Add(event)
	if err != nil || dropped {
		t.Fatalf("Add(%+v): dropped=%v error=%v", event, dropped, err)
	}
	return pane
}

func TestLessonScenario(t *testing.T) {
	e := testEngine(t, 10, 15, "accumulating")
	for _, event := range []Event{{"checkout", 2, 100}, {"checkout", 7, 200}, {"checkout", 12, 50}} {
		if addEvent(t, e, event) != nil {
			t.Fatal("event-time order alone must not cause a firing")
		}
	}
	changes, err := e.AdvanceWatermark(10)
	if err != nil || len(changes) != 1 || changes[0].Pane.Value != 300 || changes[0].Pane.Timing != "ON-TIME" {
		t.Fatalf("watermark 10: %+v, %v", changes, err)
	}
	late := addEvent(t, e, Event{"checkout", 5, 25})
	if late == nil || late.Value != 325 || late.Revision != 2 || late.Timing != "LATE UPDATE" {
		t.Fatalf("late pane: %+v", late)
	}
	changes, err = e.AdvanceWatermark(20)
	if err != nil || len(changes) != 1 || changes[0].Pane.Key.Start != 10 || changes[0].Pane.Value != 50 {
		t.Fatalf("watermark 20: %+v, %v", changes, err)
	}
	if _, _, err := e.Add(Event{"checkout", 8, 1}); err != nil {
		t.Fatal(err)
	}
	changes, err = e.AdvanceWatermark(25)
	if err != nil || len(changes) != 1 || changes[0].GC == nil || changes[0].GC.Start != 0 {
		t.Fatalf("garbage collection: %+v, %v", changes, err)
	}
	if pane, dropped, err := e.Add(Event{"checkout", 8, 10}); err != nil || !dropped || pane != nil {
		t.Fatalf("expired event: %+v %v %v", pane, dropped, err)
	}
	if _, exists := e.Windows[Key{"checkout", 0}]; exists || len(e.Windows) != 1 {
		t.Fatalf("expired state was recreated: %v", e.Windows)
	}
}

func TestWindowAndRetentionBoundaries(t *testing.T) {
	for _, tc := range []struct{ timestamp, start int64 }{{-11, -20}, {-10, -10}, {-1, -10}, {0, 0}, {9, 0}, {10, 10}, {20, 20}} {
		e := testEngine(t, 10, 15, "accumulating")
		addEvent(t, e, Event{"checkout", tc.timestamp, 1})
		if _, ok := e.Windows[Key{"checkout", tc.start}]; !ok {
			t.Fatalf("timestamp=%d did not land in [%d,%d)", tc.timestamp, tc.start, tc.start+10)
		}
	}
	for _, watermark := range []int64{8, 10, 20, 24, 25} {
		e := testEngine(t, 10, 15, "accumulating")
		e.AdvanceWatermark(watermark)
		pane, dropped, err := e.Add(Event{"checkout", 5, 25})
		if err != nil || dropped != (watermark >= 25) || (pane != nil) != (watermark >= 10 && watermark < 25) {
			t.Fatalf("watermark=%d: pane=%+v dropped=%v error=%v", watermark, pane, dropped, err)
		}
	}
	zero := testEngine(t, 10, 0, "accumulating")
	addEvent(t, zero, Event{"checkout", 2, 100})
	changes, _ := zero.AdvanceWatermark(10)
	if len(changes) != 2 || changes[0].Pane == nil || changes[1].GC == nil || len(zero.Windows) != 0 {
		t.Fatal("zero lateness must fire then collect at the window end")
	}
	if _, dropped, _ := zero.Add(Event{"checkout", 5, 25}); !dropped {
		t.Fatal("late event accepted with zero lateness")
	}
}

func TestWatermarkMonotonicityJumpsAndKeyIsolation(t *testing.T) {
	e := testEngine(t, 10, 15, "accumulating")
	for _, event := range []Event{{"payments", 2, 30}, {"checkout", 12, 50}, {"checkout", 2, 100}} {
		addEvent(t, e, event)
	}
	changes, _ := e.AdvanceWatermark(35)
	var values []string
	for _, change := range changes {
		if change.Pane != nil {
			values = append(values, fmt.Sprintf("%s/%d=%d", change.Pane.Key.Service, change.Pane.Key.Start, change.Pane.Value))
		}
	}
	if !reflect.DeepEqual(values, []string{"checkout/0=100", "checkout/10=50", "payments/0=30"}) || len(e.Windows) != 0 {
		t.Fatalf("jump/key ordering: %v windows=%v", values, e.Windows)
	}
	if _, err := e.AdvanceWatermark(34); err == nil || e.Watermark != 35 {
		t.Fatal("backward watermark must be rejected without mutation")
	}
	if changes, err := e.AdvanceWatermark(35); err != nil || len(changes) != 0 {
		t.Fatal("repeated watermark must not emit the same panes")
	}
}

func TestPanesAndRevisionAwareSinks(t *testing.T) {
	for _, mode := range []string{"accumulating", "discarding"} {
		e := testEngine(t, 60, 120, mode)
		addEvent(t, e, Event{"checkout", 2, 250})
		early, err := e.Early(Key{"checkout", 0})
		if err != nil {
			t.Fatal(err)
		}
		addEvent(t, e, Event{"checkout", 7, 200})
		onTime, _ := e.AdvanceWatermark(60)
		late := addEvent(t, e, Event{"checkout", 5, 50})
		panes := []Pane{early, *onTime[0].Pane, *late}
		want := []int64{250, 450, 500}
		if mode == "discarding" {
			want = []int64{250, 200, 50}
		}
		for i, pane := range panes {
			if pane.Value != want[i] || pane.Revision != uint64(i+1) {
				t.Fatalf("%s pane %d=%+v", mode, i, pane)
			}
		}
		// Reverse delivery order and replay every pane. Both sinks must stay at 500.
		var revisions RevisionSink
		var additions AdditiveSink
		for _, pane := range []Pane{panes[2], panes[0], panes[1], panes[2], panes[1], panes[0]} {
			if mode == "accumulating" {
				if _, err := revisions.Apply(pane); err != nil {
					t.Fatal(err)
				}
			} else if _, err := additions.Apply(pane); err != nil {
				t.Fatal(err)
			}
		}
		if mode == "accumulating" && revisions.Rows[late.windowID()].Value != 500 {
			t.Fatal("revision-aware replacement is incorrect")
		}
		if mode == "discarding" && additions.Rows[late.windowID()] != 500 {
			t.Fatal("deduplicating addition is incorrect")
		}
		if _, err := e.Early(Key{"checkout", 0}); err == nil {
			t.Fatal("cannot fire early after the on-time boundary")
		}
	}
}

func TestInvalidInputsAreAtomic(t *testing.T) {
	for _, tc := range []struct {
		size, lateness int64
		mode           string
	}{{0, 15, "accumulating"}, {10, -1, "accumulating"}, {10, 15, "unknown"}} {
		if _, err := newEngine(tc.size, tc.lateness, tc.mode); err == nil {
			t.Fatal("invalid configuration accepted")
		}
	}
	e := testEngine(t, 10, 15, "accumulating")
	for _, event := range []Event{{"", 2, 1}, {"checkout", 2, -1}, {"checkout", math.MinInt64, 1}, {"checkout", math.MaxInt64, 1}} {
		if _, _, err := e.Add(event); err == nil || len(e.Windows) != 0 {
			t.Fatalf("invalid input mutated state: %+v", event)
		}
	}
	addEvent(t, e, Event{"checkout", 2, math.MaxInt64})
	if _, _, err := e.Add(Event{"checkout", 2, 1}); err == nil || e.Windows[Key{"checkout", 0}].Total != math.MaxInt64 {
		t.Fatal("overflow mutated the window")
	}
	if _, err := e.Early(Key{"missing", 0}); err == nil {
		t.Fatal("early pane created without state")
	}
}

func TestSinkConflictsAndModes(t *testing.T) {
	pane := Pane{Key: Key{"checkout", 0}, End: 10, Revision: 1, Value: 100, Mode: "accumulating"}
	var sink RevisionSink
	sink.Apply(pane)
	pane.Value++
	if _, err := sink.Apply(pane); err == nil {
		t.Fatal("conflicting revision accepted")
	}
	pane.Mode = "discarding"
	if _, err := sink.Apply(pane); err == nil {
		t.Fatal("discarding value used as a replacement")
	}
	var additive AdditiveSink
	additive.Apply(pane)
	pane.Value++
	if _, err := additive.Apply(pane); err == nil {
		t.Fatal("conflicting duplicate pane accepted")
	}
	pane.Mode = "accumulating"
	if _, err := additive.Apply(pane); err == nil {
		t.Fatal("accumulating value added as a delta")
	}
}

func TestCLIExperimentsAndInteractiveCommands(t *testing.T) {
	for _, tc := range []struct{ experiment, want string }{
		{"baseline", "LATE UPDATE checkout [0,10) value=325"},
		{"duplicate", "ON-TIME checkout [0,10) value=400"},
		{"zero-lateness", "DROP late event: {Service:checkout EventTime:5 Count:25}"},
		{"large-window", "checkout [0,60) total=385"},
		{"stalled-watermark", "STATE watermark=unset windows=2"},
		{"another-service", "ON-TIME payments [0,10) value=300"},
		{"panes", "Naive pane sum (accumulating): 1200"},
	} {
		var output, logs bytes.Buffer
		if err := run([]string{"-experiment=" + tc.experiment, "-debug"}, nil, &output, &logs); err != nil || !strings.Contains(output.String(), tc.want) {
			t.Fatalf("%s: error=%v output=%s", tc.experiment, err, output.String())
		}
	}
	input := "# manual event-time example\nevent checkout 5 25\nearly checkout 0\nwatermark 10\nstate\nquit\n"
	var output, logs bytes.Buffer
	if err := run([]string{"-interactive"}, strings.NewReader(input), &output, &logs); err != nil || !strings.Contains(output.String(), "EARLY checkout [0,10) value=25") || logs.Len() != 0 {
		t.Fatalf("interactive: %v %s %s", err, output.String(), logs.String())
	}
	for _, command := range []string{"unknown", "event checkout bad 1", "event checkout 2 bad", "watermark bad", "early checkout bad", "early checkout 0"} {
		if err := run([]string{"-interactive"}, strings.NewReader(command), io.Discard, io.Discard); err == nil {
			t.Fatalf("invalid command accepted: %s", command)
		}
	}
	for _, args := range [][]string{{"-experiment=unknown"}, {"-window-size=0"}, {"-interactive", "-experiment=panes"}, {"unexpected"}} {
		if err := run(args, nil, io.Discard, io.Discard); err == nil {
			t.Fatalf("invalid CLI accepted: %v", args)
		}
	}
}
