package main

import (
	"fmt"
	"hash/fnv"
	"math"
	"strings"
)

const windowSize int64 = 60

// Event is a nonnegative delta in one synthetic metric family. ID is stable
// across retries and globally unique across services and windows in this lab.
type Event struct {
	ID      string
	Service string
	Time    int64 // nonnegative event-time seconds, independent of arrival order
	Count   int64
}

type OutputKey struct {
	Service string
	Window  int64
}

type Key struct {
	OutputKey
	Shard uint32
}

type Config struct {
	Shards          uint32
	AllowedLateness int64
	DisableDedup    bool // deliberate failure injection
}

type Stats struct{ Accepted, Duplicates, LateDrops int64 }

// Engine is deliberately single-threaded and in memory. Neither dedup state nor
// partial aggregates are collected; see the retention discussion in the guide.
type Engine struct {
	config    Config
	seen      map[string]Event
	partials  map[Key]int64
	totals    map[OutputKey]int64
	revisions map[OutputKey]int64
	watermark int64
	Stats     Stats
}

func NewEngine(config Config) (*Engine, error) {
	if config.Shards == 0 || config.AllowedLateness < 0 {
		return nil, fmt.Errorf("shards must be positive and allowed lateness nonnegative")
	}
	return &Engine{
		config: config, seen: make(map[string]Event), partials: make(map[Key]int64),
		totals: make(map[OutputKey]int64), revisions: make(map[OutputKey]int64), watermark: -1,
	}, nil
}

func shardFor(id string, shards uint32) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return h.Sum32() % shards // constructor guarantees a nonzero divisor
}

func (e *Engine) Add(event Event) (string, error) {
	if strings.TrimSpace(event.ID) == "" || strings.TrimSpace(event.Service) == "" || event.Count < 0 || event.Time < 0 {
		return "", fmt.Errorf("event needs ID, service, nonnegative seconds and delta count")
	}
	start := event.Time / windowSize * windowSize
	if start > math.MaxInt64-windowSize || e.config.AllowedLateness > math.MaxInt64-start-windowSize {
		return "", fmt.Errorf("window expiry overflows int64")
	}
	// Expiry takes precedence over dedup: a replay after expiry is a late drop.
	if e.watermark >= start+windowSize+e.config.AllowedLateness {
		e.Stats.LateDrops++
		return "expired", nil
	}
	if !e.config.DisableDedup {
		if previous, found := e.seen[event.ID]; found {
			if previous != event {
				return "", fmt.Errorf("event ID %q reused with a different payload", event.ID)
			}
			e.Stats.Duplicates++
			return "duplicate", nil
		}
	}
	output := OutputKey{event.Service, start}
	// Guard the final sum, not just each partial. Reject before mutating any state.
	if event.Count > math.MaxInt64-e.totals[output] {
		return "", fmt.Errorf("aggregate count overflows int64")
	}
	key := Key{output, shardFor(event.ID, e.config.Shards)}
	e.partials[key] += event.Count
	e.totals[output] += event.Count
	if !e.config.DisableDedup {
		e.seen[event.ID] = event
	}
	e.Stats.Accepted++
	return "accepted", nil
}

// AdvanceWatermark changes eligibility only. Snapshots are explicit, not timers.
func (e *Engine) AdvanceWatermark(seconds int64) error {
	if seconds < 0 || seconds < e.watermark {
		return fmt.Errorf("watermarks must be nonnegative and monotonic")
	}
	e.watermark = seconds
	return nil
}

func (e *Engine) Merge() map[OutputKey]int64 {
	results := make(map[OutputKey]int64)
	for key, count := range e.partials {
		results[key.OutputKey] += count // Add already checked each output's total
	}
	return results
}

// Snapshot issues an accumulating total with a monotonically increasing local
// revision. Restart-safe revision allocation is a production responsibility.
func (e *Engine) Snapshot(key OutputKey) (Result, error) {
	count, found := e.totals[key]
	if !found || e.revisions[key] == math.MaxInt64 {
		return Result{}, fmt.Errorf("unknown output key or exhausted revision sequence")
	}
	e.revisions[key]++
	return Result{Revision: e.revisions[key], Count: count}, nil
}
