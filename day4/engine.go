package main

import (
	"fmt"
	"math"
	"sort"
)

type Event struct {
	Service   string
	EventTime int64 // seconds, not arrival time
	Count     int64 // nonoverlapping delta contribution; no deduplication
}

type Key struct {
	Service string
	Start   int64
}

type WindowState struct {
	Total, Pending int64
	OnTimeEmitted  bool
	Revision       uint64
}

type Pane struct {
	Key      Key
	End      int64
	Timing   string
	Value    int64
	Revision uint64
	Mode     string
}

type Change struct {
	Pane *Pane
	GC   *Key
}

type Engine struct {
	Watermark int64
	Windows   map[Key]*WindowState
	size      int64
	lateness  int64
	mode      string
}

func newEngine(size, lateness int64, mode string) (*Engine, error) {
	if size <= 0 || lateness < 0 || (mode != "accumulating" && mode != "discarding") {
		return nil, fmt.Errorf("use positive window size, nonnegative allowed lateness, and accumulating or discarding mode")
	}
	return &Engine{Watermark: math.MinInt64, Windows: make(map[Key]*WindowState), size: size, lateness: lateness, mode: mode}, nil
}

// Floor division assigns pre-epoch timestamps correctly too: -1 belongs in
// [-10,0), whereas Go's truncating integer division alone would produce [0,10).
func (e *Engine) bounds(timestamp int64) (start, end, expiry int64, err error) {
	remainder := timestamp % e.size
	start = timestamp - remainder
	if remainder < 0 {
		if start < math.MinInt64+e.size {
			return 0, 0, 0, fmt.Errorf("window start overflows int64")
		}
		start -= e.size
	}
	if start > math.MaxInt64-e.size {
		return 0, 0, 0, fmt.Errorf("window end overflows int64")
	}
	end = start + e.size
	if end > math.MaxInt64-e.lateness {
		return 0, 0, 0, fmt.Errorf("window expiry overflows int64")
	}
	return start, end, end + e.lateness, nil
}

// Add returns an optional late pane, whether the event was dropped, and an error.
// The simulator's explicit retention rule is watermark >= end + lateness.
func (e *Engine) Add(event Event) (*Pane, bool, error) {
	if event.Service == "" || event.Count < 0 {
		return nil, false, fmt.Errorf("event needs a service and a nonnegative delta count")
	}
	start, end, expiry, err := e.bounds(event.EventTime)
	if err != nil {
		return nil, false, err
	}
	if e.Watermark >= expiry {
		return nil, true, nil // Never recreate state after garbage collection.
	}
	key := Key{event.Service, start}
	state := e.Windows[key]
	if state == nil {
		state = &WindowState{OnTimeEmitted: e.Watermark >= end}
	}
	if event.Count > math.MaxInt64-state.Total {
		return nil, false, fmt.Errorf("window count overflows int64")
	}
	state.Total += event.Count
	state.Pending += event.Count
	e.Windows[key] = state
	if e.Watermark >= end {
		pane := e.emit(key, state, "LATE UPDATE")
		return &pane, false, nil
	}
	return nil, false, nil
}

func sortedKeys(windows map[Key]*WindowState) []Key {
	keys := make([]Key, 0, len(windows))
	for key := range windows {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Service != keys[j].Service {
			return keys[i].Service < keys[j].Service
		}
		return keys[i].Start < keys[j].Start
	})
	return keys
}

func (e *Engine) emit(key Key, state *WindowState, timing string) Pane {
	value := state.Total
	if e.mode == "discarding" {
		value = state.Pending
	}
	state.Pending = 0
	state.Revision++
	return Pane{Key: key, End: key.Start + e.size, Timing: timing, Value: value, Revision: state.Revision, Mode: e.mode}
}

func (e *Engine) AdvanceWatermark(watermark int64) ([]Change, error) {
	if watermark < e.Watermark {
		return nil, fmt.Errorf("watermark cannot move backward from %d to %d", e.Watermark, watermark)
	}
	e.Watermark = watermark
	var changes []Change
	for _, key := range sortedKeys(e.Windows) {
		state := e.Windows[key]
		end := key.Start + e.size
		// A jump can fire the on-time pane and then collect the state in one call.
		if watermark >= end && !state.OnTimeEmitted {
			state.OnTimeEmitted = true
			pane := e.emit(key, state, "ON-TIME")
			changes = append(changes, Change{Pane: &pane})
		}
		if watermark >= end+e.lateness {
			delete(e.Windows, key)
			collected := key
			changes = append(changes, Change{GC: &collected})
		}
	}
	return changes, nil
}

// Early is a manual trigger, not a processing-time clock or a Beam runner timer.
func (e *Engine) Early(key Key) (Pane, error) {
	state := e.Windows[key]
	if state == nil || e.Watermark >= key.Start+e.size {
		return Pane{}, fmt.Errorf("early firing needs an existing window before its end")
	}
	return e.emit(key, state, "EARLY"), nil
}
