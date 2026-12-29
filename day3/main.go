package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"sort"
)

// Milliseconds throughout this lab. Buckets are noncumulative, as in OTLP.
var boundaries = [4]float64{100, 200, 500, 1000}

type Metric struct {
	Service, Region, Pod string
	Status               int
	Count                int64
	LatencySum           float64
	Buckets              [5]int64
	Bounds               [4]float64
	Temporality          string
}

// Pod is empty in the normal output key. Source identity remains on Metric.
type Key struct {
	Service, Region string
	Status          int
	Pod             string
}

type Accumulator struct {
	Count      int64
	LatencySum float64
	Buckets    [5]int64
}

// Merge sufficient statistics; calculate averages and quantiles only afterward.
func merge(a, b Accumulator) Accumulator {
	a.Count += b.Count
	a.LatencySum += b.LatencySum
	for i := range a.Buckets {
		a.Buckets[i] += b.Buckets[i]
	}
	return a
}

func average(a Accumulator) float64 {
	if a.Count == 0 {
		return math.NaN()
	}
	return a.LatencySum / float64(a.Count)
}

// quantile assumes a uniform distribution within the selected finite bucket.
// An unbounded final bucket cannot provide a finite interpolated answer.
func quantile(a Accumulator, q float64) float64 {
	if a.Count == 0 || math.IsNaN(q) || q <= 0 || q > 1 {
		return math.NaN()
	}
	target := q * float64(a.Count)
	var cumulative int64
	lower := 0.0
	for i, count := range a.Buckets {
		previous := cumulative
		cumulative += count
		if float64(cumulative) >= target {
			if i == len(boundaries) {
				return math.NaN()
			}
			fraction := (target - float64(previous)) / float64(count)
			return lower + fraction*(boundaries[i]-lower)
		}
		if i < len(boundaries) {
			lower = boundaries[i]
		}
	}
	return math.NaN()
}

func cumulativeBuckets(a Accumulator) [5]int64 {
	result := a.Buckets
	for i := 1; i < len(result); i++ {
		result[i] += result[i-1]
	}
	return result
}

func validate(m Metric) error {
	if m.Temporality != "delta" {
		return fmt.Errorf("pod %s: expected delta data; convert cumulative streams by original source identity before aggregation", m.Pod)
	}
	if m.Bounds != boundaries {
		return fmt.Errorf("pod %s: incompatible histogram boundaries %v; expected %v", m.Pod, m.Bounds, boundaries)
	}
	if m.Service == "" || m.Region == "" || m.Pod == "" || m.Status < 100 || m.Status > 599 {
		return fmt.Errorf("pod %s: invalid source identity or HTTP status", m.Pod)
	}
	if m.Count < 0 || m.LatencySum < 0 || math.IsNaN(m.LatencySum) || math.IsInf(m.LatencySum, 0) {
		return fmt.Errorf("pod %s: invalid count or latency sum", m.Pod)
	}
	var count int64
	for _, bucket := range m.Buckets {
		if bucket < 0 {
			return fmt.Errorf("pod %s: negative histogram bucket", m.Pod)
		}
		count += bucket
	}
	if count != m.Count || (m.Count == 0 && m.LatencySum != 0) {
		return fmt.Errorf("pod %s: histogram count/sum inconsistent with observations", m.Pod)
	}
	return nil
}

// aggregate simulates local partitions and a merge of partial results. It does
// not start distributed workers, deduplicate inputs, or convert temporality.
func aggregate(events []Metric, shards int, keepPod, dropStatus bool, logger *slog.Logger) (map[Key]Accumulator, error) {
	if shards < 1 || shards > max(1, len(events)) {
		return nil, fmt.Errorf("shards must be between 1 and %d", max(1, len(events)))
	}
	partials := make([]map[Key]Accumulator, shards)
	for i := range partials {
		partials[i] = make(map[Key]Accumulator)
	}
	for i, event := range events {
		// Check compatibility while source information is still available.
		if err := validate(event); err != nil {
			return nil, err
		}
		key := Key{Service: event.Service, Region: event.Region, Status: event.Status}
		if keepPod {
			key.Pod = event.Pod
		}
		if dropStatus {
			key.Status = 0
		}
		input := Accumulator{event.Count, event.LatencySum, event.Buckets}
		shard := i % shards
		partials[shard][key] = merge(partials[shard][key], input)
		logger.Debug("input merged", "pod", event.Pod, "shard", shard, "output_key", key,
			"input_count", input.Count, "partial_count", partials[shard][key].Count)
	}
	groups := make(map[Key]Accumulator)
	for shard, partial := range partials {
		for key, value := range partial {
			groups[key] = merge(groups[key], value)
			logger.Debug("partial merged", "shard", shard, "output_key", key, "group_count", groups[key].Count)
		}
	}
	return groups, nil
}

func sampleMetrics() []Metric {
	return []Metric{
		{Service: "checkout", Region: "us-east1", Pod: "pod-a", Status: 200,
			Count: 100, LatencySum: 15000, Buckets: [5]int64{50, 30, 15, 5, 0}, Bounds: boundaries, Temporality: "delta"},
		{Service: "checkout", Region: "us-east1", Pod: "pod-b", Status: 200,
			Count: 100, LatencySum: 20000, Buckets: [5]int64{30, 40, 20, 10, 0}, Bounds: boundaries, Temporality: "delta"},
		{Service: "checkout", Region: "us-east1", Pod: "pod-c", Status: 500,
			Count: 10, LatencySum: 4000, Buckets: [5]int64{0, 2, 6, 2, 0}, Bounds: boundaries, Temporality: "delta"},
	}
}

func run(args []string, output, debugOutput io.Writer) error {
	flags := flag.NewFlagSet("day3", flag.ContinueOnError)
	flags.SetOutput(debugOutput)
	debug := flags.Bool("debug", false, "show source, output key, partial counts, and histogram conversion")
	shards := flags.Int("shards", 1, "number of local partitions, from 1 to the input count")
	experiment := flags.String("experiment", "baseline", "baseline, duplicate, by-pod, drop-status, schema, cumulative, or unbounded-p99")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments: %v", flags.Args())
	}
	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(debugOutput, &slog.HandlerOptions{Level: level}))
	events := sampleMetrics()
	keepPod, dropStatus := false, false
	switch *experiment {
	case "baseline":
	case "duplicate":
		events = append(events, events[0])
	case "by-pod":
		keepPod = true
	case "drop-status":
		dropStatus = true
	case "schema":
		events[1].Bounds[1] = 250
	case "cumulative":
		events[0].Temporality = "cumulative"
	case "unbounded-p99":
		events[0].Buckets = [5]int64{50, 30, 15, 4, 1}
		events[1].Buckets = [5]int64{30, 40, 20, 8, 2}
	default:
		return fmt.Errorf("unknown experiment %q; see -help", *experiment)
	}
	groups, err := aggregate(events, *shards, keepPod, dropStatus, logger)
	if err != nil {
		return err
	}
	keys := make([]Key, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.Service != b.Service {
			return a.Service < b.Service
		}
		if a.Region != b.Region {
			return a.Region < b.Region
		}
		if a.Status != b.Status {
			return a.Status < b.Status
		}
		return a.Pod < b.Pod
	})
	var total Accumulator
	var errors int64
	for _, key := range keys {
		value := groups[key]
		fmt.Fprintf(output, "%+v count=%d avg=%.2fms p99=%.2fms\n", key, value.Count, average(value), quantile(value, 0.99))
		total = merge(total, value)
		if key.Status >= 500 {
			errors += value.Count
		}
	}
	fmt.Fprintf(output, "Output groups: %d\nTotal requests: %d\n", len(groups), total.Count)
	if dropStatus {
		fmt.Fprintln(output, "Error rate: unavailable (status removed from output key)")
	} else {
		fmt.Fprintf(output, "HTTP 5xx errors: %d\nError rate: %.2f%%\n", errors, 100*float64(errors)/float64(total.Count))
	}
	fmt.Fprintf(output, "Global average: %.2fms\nGlobal p99: %.2fms\n", average(total), quantile(total, 0.99))
	logger.Debug("histogram representations", "noncumulative", total.Buckets, "cumulative", cumulativeBuckets(total))
	return nil
}

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
