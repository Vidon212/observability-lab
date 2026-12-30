package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"reflect"
	"strings"
	"time"

	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/mtime"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/window"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/window/trigger"
	_ "github.com/apache/beam/sdks/v2/go/pkg/beam/runners/direct"
)

type Metric struct {
	Service string
	Seconds int64
	Count   int64
}

func init() {
	beam.RegisterType(reflect.TypeOf(Metric{}))
	beam.RegisterFunction(decodeMetric)
	beam.RegisterFunction(assignTimestamp)
	beam.RegisterFunction(toKV)
	beam.RegisterFunction(add)
	beam.RegisterFunction(formatResult)
	beam.RegisterFunction(printResult)
}

// decodeMetric models the payload boundary without connecting to Pub/Sub.
// Pointers distinguish a missing required field from a valid zero value.
func decodeMetric(payload []byte) (Metric, error) {
	var wire struct {
		Service *string `json:"service"`
		Seconds *int64  `json:"seconds"`
		Count   *int64  `json:"count"`
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return Metric{}, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return Metric{}, fmt.Errorf("payload must contain exactly one JSON object")
	}
	if wire.Service == nil || wire.Seconds == nil || wire.Count == nil {
		return Metric{}, fmt.Errorf("service, seconds, and count are required")
	}
	m := Metric{*wire.Service, *wire.Seconds, *wire.Count}
	if _, _, err := assignTimestamp(m); err != nil {
		return Metric{}, err
	}
	return m, nil
}

func assignTimestamp(m Metric) (beam.EventTime, Metric, error) {
	if strings.TrimSpace(m.Service) == "" || m.Count < 0 {
		return 0, Metric{}, fmt.Errorf("metric needs a service and nonnegative delta count")
	}
	timestamp := mtime.FromTime(time.Unix(m.Seconds, 0))
	if timestamp.Milliseconds()/1000 != m.Seconds {
		return 0, Metric{}, fmt.Errorf("event timestamp is outside Beam's representable range")
	}
	return timestamp, m, nil
}

func toKV(m Metric) (string, int64) { return m.Service, m.Count }
func add(a, b int64) (int64, error) {
	if a < 0 || b < 0 || b > math.MaxInt64-a {
		return 0, fmt.Errorf("delta count sum is negative or overflows int64")
	}
	return a + b, nil
}

func formatResult(w beam.Window, service string, count int64) (string, error) {
	interval, ok := w.(window.IntervalWindow)
	if !ok {
		return "", fmt.Errorf("expected an interval window, got %T", w)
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

func aggregate(s beam.Scope, input beam.PCollection, kind string) beam.PCollection {
	timestamped := beam.ParDo(s, assignTimestamp, input)
	fn := window.NewFixedWindows(10 * time.Second)
	if kind == "sliding" {
		fn = window.NewSlidingWindows(5*time.Second, 10*time.Second)
	}
	windowed := beam.WindowInto(s, fn, timestamped)
	keyed := beam.ParDo(s, toKV, windowed)
	return beam.CombinePerKey(s, add, keyed)
}

// policyExample is type/graph-tested only. Direct Runner results do not prove
// support for these processing-time triggers, watermarks, or late pane firings.
func policyExample(s beam.Scope, timestamped beam.PCollection) beam.PCollection {
	return beam.WindowInto(s, window.NewFixedWindows(time.Minute), timestamped,
		beam.AllowedLateness(2*time.Minute), beam.PanesAccumulate(),
		beam.Trigger(trigger.AfterEndOfWindow().
			EarlyFiring(trigger.AfterProcessingTime().PlusDelay(10*time.Second)).
			LateFiring(trigger.AfterCount(1))))
}

func samplePayloads() [][]byte {
	return [][]byte{
		[]byte(`{"service":"checkout","seconds":2,"count":100}`),
		[]byte(`{"service":"checkout","seconds":7,"count":200}`),
		[]byte(`{"service":"checkout","seconds":12,"count":50}`),
		[]byte(`{"service":"checkout","seconds":5,"count":25}`),
		[]byte(`{"service":"payments","seconds":8,"count":300}`),
		[]byte(`{"service":"payments","seconds":15,"count":100}`),
	}
}

func readPayloads(filename string) ([][]byte, error) {
	if filename == "" {
		return samplePayloads(), nil
	}
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var payloads [][]byte
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if len(bytes.TrimSpace(scanner.Bytes())) > 0 {
			payloads = append(payloads, bytes.Clone(scanner.Bytes()))
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return payloads, nil
}

func main() {
	runner := flag.String("runner", "direct", "local runner; only direct is enabled")
	kind := flag.String("window", "fixed", "fixed (10s) or sliding (10s wide, every 5s)")
	input := flag.String("input", "", "optional local JSONL file; default is six synthetic payloads")
	flag.Parse()
	beam.Init()
	if *runner != "direct" || (*kind != "fixed" && *kind != "sliding") || flag.NArg() != 0 {
		log.Fatal("use --runner=direct and --window=fixed or sliding; no cloud runner is enabled")
	}
	payloads, err := readPayloads(*input)
	if err != nil {
		log.Fatal(err)
	}
	p, s := beam.NewPipelineWithRoot()
	inputCollection := beam.CreateList(s, payloads)
	metrics := beam.ParDo(s, decodeMetric, inputCollection)
	combined := aggregate(s, metrics, *kind)
	// A sink has no output PCollection: the lesson's ParDo must be ParDo0.
	beam.ParDo0(s, printResult, combined)
	if _, err := beam.Run(context.Background(), *runner, p); err != nil {
		log.Fatal(err)
	}
}
