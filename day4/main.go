package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"strconv"
	"strings"
)

type console struct {
	engine *Engine
	out    io.Writer
	logger *slog.Logger
}

func (c console) pane(p Pane) {
	fmt.Fprintf(c.out, "%s %s [%d,%d) value=%d revision=%d mode=%s\n", p.Timing, p.Key.Service, p.Key.Start, p.End, p.Value, p.Revision, p.Mode)
}

func (c console) add(event Event) error {
	pane, dropped, err := c.engine.Add(event)
	if err != nil {
		return err
	}
	if dropped {
		fmt.Fprintf(c.out, "DROP late event: %+v\n", event)
	} else {
		start, end, expiry, _ := c.engine.bounds(event.EventTime)
		c.logger.Debug("event accepted", "service", event.Service, "event_time", event.EventTime,
			"window_start", start, "window_end", end, "expiry", expiry, "watermark", watermarkText(c.engine.Watermark))
	}
	if pane != nil {
		c.pane(*pane)
	}
	return nil
}

func (c console) watermark(value int64) error {
	changes, err := c.engine.AdvanceWatermark(value)
	if err != nil {
		return err
	}
	fmt.Fprintf(c.out, "Watermark advanced to %d\n", value)
	for _, change := range changes {
		if change.Pane != nil {
			c.pane(*change.Pane)
		} else {
			fmt.Fprintf(c.out, "GC window: %+v\n", *change.GC)
		}
	}
	return nil
}

func watermarkText(value int64) string {
	if value == math.MinInt64 {
		return "unset"
	}
	return fmt.Sprint(value)
}

func (c console) state() {
	fmt.Fprintf(c.out, "STATE watermark=%s windows=%d\n", watermarkText(c.engine.Watermark), len(c.engine.Windows))
	for _, key := range sortedKeys(c.engine.Windows) {
		state := c.engine.Windows[key]
		fmt.Fprintf(c.out, "  %s [%d,%d) total=%d pending=%d revision=%d\n", key.Service, key.Start, key.Start+c.engine.size, state.Total, state.Pending, state.Revision)
	}
}

func interactive(c console, input io.Reader) error {
	fmt.Fprintln(c.out, "Commands: event SERVICE SECOND COUNT | watermark SECOND | early SERVICE WINDOW_START | state | quit")
	scanner := bufio.NewScanner(input)
	for line := 1; scanner.Scan(); line++ {
		text := strings.TrimSpace(scanner.Text())
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		fields := strings.Fields(text)
		var err error
		switch {
		case fields[0] == "event" && len(fields) == 4:
			var timestamp, count int64
			timestamp, err = strconv.ParseInt(fields[2], 10, 64)
			if err == nil {
				count, err = strconv.ParseInt(fields[3], 10, 64)
			}
			if err == nil {
				err = c.add(Event{fields[1], timestamp, count})
			}
		case fields[0] == "watermark" && len(fields) == 2:
			var value int64
			value, err = strconv.ParseInt(fields[1], 10, 64)
			if err == nil {
				err = c.watermark(value)
			}
		case fields[0] == "early" && len(fields) == 3:
			var start int64
			start, err = strconv.ParseInt(fields[2], 10, 64)
			if err == nil {
				var pane Pane
				pane, err = c.engine.Early(Key{fields[1], start})
				if err == nil {
					c.pane(pane)
				}
			}
		case fields[0] == "state" && len(fields) == 1:
			c.state()
		case fields[0] == "quit" && len(fields) == 1:
			return nil
		default:
			err = fmt.Errorf("unknown command or wrong argument count")
		}
		if err != nil {
			return fmt.Errorf("line %d: %w", line, err)
		}
	}
	return scanner.Err()
}

func demo(c console, experiment string) error {
	if err := c.add(Event{"checkout", 2, 100}); err != nil {
		return err
	}
	if experiment == "duplicate" {
		if err := c.add(Event{"checkout", 2, 100}); err != nil {
			return err
		}
	}
	for _, event := range []Event{{"checkout", 7, 200}, {"checkout", 12, 50}} {
		if err := c.add(event); err != nil {
			return err
		}
	}
	if experiment == "another-service" {
		if err := c.add(Event{"payments", 8, 300}); err != nil {
			return err
		}
	}
	if experiment != "stalled-watermark" {
		if err := c.watermark(10); err != nil {
			return err
		}
	}
	if err := c.add(Event{"checkout", 5, 25}); err != nil {
		return err
	}
	if experiment != "stalled-watermark" {
		for _, watermark := range []int64{20, 25} {
			if err := c.watermark(watermark); err != nil {
				return err
			}
		}
	}
	if err := c.add(Event{"checkout", 8, 10}); err != nil {
		return err
	}
	c.state()
	return nil
}

func paneDemo(out io.Writer) error {
	for _, mode := range []string{"accumulating", "discarding"} {
		engine, _ := newEngine(60, 120, mode)
		engine.Add(Event{"checkout", 2, 250})
		early, _ := engine.Early(Key{"checkout", 0})
		engine.Add(Event{"checkout", 7, 200})
		changes, _ := engine.AdvanceWatermark(60)
		late, _, _ := engine.Add(Event{"checkout", 5, 50})
		panes := []Pane{early, *changes[0].Pane, *late}
		var naive int64
		for _, pane := range panes {
			naive += pane.Value
			console{out: out}.pane(pane)
		}
		fmt.Fprintf(out, "Naive pane sum (%s): %d\n", mode, naive)
		// Replay both a duplicate and an older pane after the latest one.
		replayed := append(panes, panes[2], panes[0])
		if mode == "accumulating" {
			var sink RevisionSink
			for _, pane := range replayed {
				if _, err := sink.Apply(pane); err != nil {
					return err
				}
			}
			fmt.Fprintf(out, "Revision-aware sink: %d\n", sink.Rows[late.windowID()].Value)
		} else {
			var sink AdditiveSink
			for _, pane := range replayed {
				if _, err := sink.Apply(pane); err != nil {
					return err
				}
			}
			fmt.Fprintf(out, "Deduplicating additive sink: %d\n", sink.Rows[late.windowID()])
		}
	}
	return nil
}

func run(args []string, input io.Reader, output, debugOutput io.Writer) error {
	flags := flag.NewFlagSet("day4", flag.ContinueOnError)
	flags.SetOutput(debugOutput)
	size := flags.Int64("window-size", 10, "fixed window size in seconds")
	lateness := flags.Int64("allowed-lateness", 15, "retention after window end in watermark seconds")
	mode := flags.String("mode", "accumulating", "accumulating or discarding panes")
	debug := flags.Bool("debug", false, "log accepted events and their assigned windows")
	manual := flags.Bool("interactive", false, "read event, watermark, early, state, and quit commands from stdin")
	experiment := flags.String("experiment", "baseline", "baseline, duplicate, zero-lateness, large-window, stalled-watermark, another-service, or panes")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments")
	}
	switch *experiment {
	case "baseline", "duplicate", "stalled-watermark", "another-service":
	case "zero-lateness":
		*lateness = 0
	case "large-window":
		*size = 60
	case "panes":
	default:
		return fmt.Errorf("unknown experiment %q", *experiment)
	}
	engine, err := newEngine(*size, *lateness, *mode)
	if err != nil {
		return err
	}
	if *manual && *experiment != "baseline" {
		return fmt.Errorf("interactive mode cannot be combined with a preset experiment")
	}
	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	c := console{engine: engine, out: output, logger: slog.New(slog.NewTextHandler(debugOutput, &slog.HandlerOptions{Level: level}))}
	if *manual {
		return interactive(c, input)
	}
	if *experiment == "panes" {
		return paneDemo(output)
	}
	return demo(c, *experiment)
}

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
