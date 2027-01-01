package main

import (
	"context"
	"flag"
	"fmt"
	"hash/fnv"
	"log"
	"math"
	"reflect"
	"strings"
	"time"

	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/mtime"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/window"
	_ "github.com/apache/beam/sdks/v2/go/pkg/beam/runners/direct"
)

type Metric struct {
	ID      string
	Service string
	Seconds int64
	Count   int64
}

type ShardKey struct {
	Service string
	Shard   uint32
}

type assignShardFn struct{ Shards uint32 }

func init() {
	beam.RegisterType(reflect.TypeOf(Metric{}))
	beam.RegisterType(reflect.TypeOf(ShardKey{}))
	beam.RegisterType(reflect.TypeOf((*assignShardFn)(nil)).Elem())
	beam.RegisterFunction(assignTimestamp)
	beam.RegisterFunction(add)
	beam.RegisterFunction(removeShard)
	beam.RegisterFunction(formatResult)
	beam.RegisterFunction(printResult)
}

func assignTimestamp(m Metric) (beam.EventTime, Metric, error) {
	if strings.TrimSpace(m.ID) == "" || strings.TrimSpace(m.Service) == "" || m.Seconds < 0 || m.Count < 0 {
		return 0, Metric{}, fmt.Errorf("ID, service, nonnegative seconds and count required")
	}
	timestamp := mtime.FromTime(time.Unix(m.Seconds, 0))
	if timestamp.Milliseconds()/1000 != m.Seconds {
		return 0, Metric{}, fmt.Errorf("timestamp outside Beam range")
	}
	return timestamp, m, nil
}

func (fn *assignShardFn) ProcessElement(m Metric) (ShardKey, int64, error) {
	if fn.Shards == 0 {
		return ShardKey{}, 0, fmt.Errorf("shards must be positive")
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(m.ID))
	return ShardKey{m.Service, h.Sum32() % fn.Shards}, m.Count, nil
}

func add(a, b int64) (int64, error) {
	if a < 0 || b < 0 || b > math.MaxInt64-a {
		return 0, fmt.Errorf("negative or overflowing count sum")
	}
	return a + b, nil
}

func removeShard(key ShardKey, count int64) (string, int64) { return key.Service, count }

// Bounded input + default single final panes: each partial contributes once.
// Do not add accumulating early/late triggers without redesigning the merge.
func aggregate(s beam.Scope, input beam.PCollection, shards uint32) beam.PCollection {
	timestamped := beam.ParDo(s, assignTimestamp, input)
	windowed := beam.WindowInto(s, window.NewFixedWindows(time.Minute), timestamped)
	sharded := beam.ParDo(s, &assignShardFn{shards}, windowed)
	partials := beam.CombinePerKey(s.Scope("PartialCounts"), add, sharded)
	originalKeys := beam.ParDo(s, removeShard, partials)
	return beam.CombinePerKey(s.Scope("FinalCounts"), add, originalKeys)
}

func formatResult(w beam.Window, service string, count int64) (string, error) {
	interval, ok := w.(window.IntervalWindow)
	if !ok {
		return "", fmt.Errorf("expected interval window")
	}
	return fmt.Sprintf("%s [%d,%d) count=%d", service, int64(interval.Start)/1000, int64(interval.End)/1000, count), nil
}

func printResult(w beam.Window, service string, count int64) error {
	text, err := formatResult(w, service, count)
	if err == nil {
		log.Print(text)
	}
	return err
}

func sampleMetrics() []Metric {
	return []Metric{
		{"a", "checkout", 5, 100}, {"b", "checkout", 20, 200}, {"c", "checkout", 45, 300},
		{"d", "checkout", 30, 50}, {"e", "payments", 10, 100}, {"f", "checkout", 60, 7},
	}
}

func main() {
	runner := flag.String("runner", "direct", "only the local direct runner is enabled")
	shards := flag.Int64("shards", 16, "deterministic internal shards")
	flag.Parse()
	beam.Init()
	if *runner != "direct" || *shards <= 0 || *shards > math.MaxUint32 || flag.NArg() != 0 {
		log.Fatal("use --runner=direct and a positive uint32 --shards value, with no positional arguments")
	}
	p, s := beam.NewPipelineWithRoot()
	results := aggregate(s, beam.CreateList(s, sampleMetrics()), uint32(*shards))
	beam.ParDo0(s, printResult, results)
	if _, err := beam.Run(context.Background(), "direct", p); err != nil {
		log.Fatal(err)
	}
}
