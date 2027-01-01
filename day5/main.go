package main

import (
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
)

func run(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("day5", flag.ContinueOnError)
	flags.SetOutput(out)
	experiment := flags.String("experiment", "baseline", "baseline, duplicate-disabled, retry-new-id, unsafe-sink, zero-lateness, panes, planning")
	shards := flags.Int64("shards", 16, "internal shards; changes distribution, not worker count")
	lateness := flags.Int64("allowed-lateness", 120, "seconds after the 60-second window end")
	debug := flags.Bool("debug", false, "print sorted per-shard state")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *shards <= 0 || *shards > math.MaxUint32 {
		return fmt.Errorf("use a positive uint32 shard count and no positional arguments")
	}
	switch *experiment {
	case "baseline", "duplicate-disabled", "retry-new-id", "unsafe-sink", "zero-lateness", "panes", "planning":
	default:
		return fmt.Errorf("unknown experiment %q", *experiment)
	}
	if *experiment == "zero-lateness" {
		*lateness = 0
	}
	e, err := NewEngine(Config{uint32(*shards), *lateness, *experiment == "duplicate-disabled"})
	if err != nil {
		return err
	}
	if *experiment == "panes" {
		return paneDemo(out)
	}
	if *experiment == "planning" {
		return planningDemo(out)
	}
	for i := 0; i < 100000; i++ {
		service := "checkout"
		if i >= 90000 {
			service = "payments"
		}
		event := Event{fmt.Sprintf("event-%d", i), service, int64(i % 60), 1}
		if _, err := e.Add(event); err != nil {
			return err
		}
		if i%10 == 0 {
			if *experiment == "retry-new-id" {
				event.ID += "-retry"
			}
			if _, err := e.Add(event); err != nil {
				return err
			}
		}
	}
	if err := e.AdvanceWatermark(60); err != nil {
		return err
	}
	key := OutputKey{"checkout", 0}
	sink := make(Sink)
	first, err := e.Snapshot(key)
	if err != nil {
		return err
	}
	if _, err := sink.Write(key, first); err != nil {
		return err
	}
	if _, err := e.Add(Event{"late-event", "checkout", 30, 25}); err != nil {
		return err
	}
	second, err := e.Snapshot(key)
	if err != nil {
		return err
	}
	if _, err := sink.Write(key, second); err != nil {
		return err
	}
	status, err := sink.Write(key, first)
	if err != nil {
		return err
	}
	if *experiment == "unsafe-sink" {
		sink[key] = first // intentional lost correction
		status = "overwritten (revision check disabled)"
	}
	fmt.Fprintln(out, "Out-of-order retry:", status)
	if err := e.AdvanceWatermark(180); err != nil {
		return err
	}
	if _, err := e.Add(Event{"expired-event", "checkout", 20, 50}); err != nil {
		return err
	}
	fmt.Fprintf(out, "Accepted: %d\nDuplicates: %d\nExpired: %d\n", e.Stats.Accepted, e.Stats.Duplicates, e.Stats.LateDrops)
	merged := e.Merge()
	fmt.Fprintf(out, "checkout [0,60) = %d\npayments [0,60) = %d\n", merged[key], merged[OutputKey{"payments", 0}])
	fmt.Fprintf(out, "Stored checkout: revision=%d count=%d\n", sink[key].Revision, sink[key].Count)
	fmt.Fprintf(out, "Internal shards: %d; occupied partial keys: %d; output keys: %d\n", *shards, len(e.partials), len(merged))
	if *debug {
		keys := make([]Key, 0, len(e.partials))
		for key := range e.partials {
			keys = append(keys, key)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].Service != keys[j].Service {
				return keys[i].Service < keys[j].Service
			}
			if keys[i].Window != keys[j].Window {
				return keys[i].Window < keys[j].Window
			}
			return keys[i].Shard < keys[j].Shard
		})
		for _, key := range keys {
			fmt.Fprintf(out, "PARTIAL %s window=%d shard=%d count=%d\n", key.Service, key.Window, key.Shard, e.partials[key])
		}
	}
	return nil
}

// The pane replacement example uses the same checked revision sink, one key per
// shard. Its final merge reads current shard totals rather than summing history.
func paneDemo(out io.Writer) error {
	sink := make(Sink)
	naive := int64(0)
	for _, pane := range []struct {
		shard string
		value Result
	}{{"A", Result{1, 100}}, {"B", Result{1, 200}}, {"A", Result{2, 150}}, {"B", Result{2, 250}}} {
		naive += pane.value.Count
		if _, err := sink.Write(OutputKey{pane.shard, 0}, pane.value); err != nil {
			return err
		}
	}
	if _, err := sink.Write(OutputKey{"A", 0}, Result{1, 100}); err != nil {
		return err
	}
	if _, err := sink.Write(OutputKey{"B", 0}, Result{2, 250}); err != nil {
		return err
	}
	fmt.Fprintf(out, "Naive accumulating pane sum: %d\nLatest shard totals: %d\n", naive, sink[OutputKey{"A", 0}].Count+sink[OutputKey{"B", 0}].Count)
	return nil
}

func planningDemo(out io.Writer) error {
	backlog, drain, err := Recovery(100000, 60000, 15*60, 150000)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Backlog: %.0f points; recovery at 150000/sec: %.1f min\n", backlog, drain/60)
	fmt.Fprintf(out, "Required capacity for 10-minute recovery: %.0f/sec\n", 100000+backlog/600)
	fmt.Fprintf(out, "Shard starting estimate: %.0f\n", math.Ceil(90000.0/7500))
	fmt.Fprintf(out, "Dedup: %.0f identities; %.2f GB logical state (decimal)\n", 100000.0*300, 100000.0*300*64/1e9)
	dailyPoints := 100000.0 * 86400
	dailyCost := 20.0*0.40*24 + 100
	fmt.Fprintf(out, "Hypothetical cost: $%.2f/day; $%.2f per billion inputs; %.0f outputs/day at 100:1\n", dailyCost, dailyCost/(dailyPoints/1e9), dailyPoints/100)
	return nil
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
