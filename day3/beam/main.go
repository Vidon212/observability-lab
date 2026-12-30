package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"reflect"

	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	_ "github.com/apache/beam/sdks/v2/go/pkg/beam/runners/direct"
)

// Inputs are nonoverlapping delta counts in one compatible window. This small
// example aggregates counts only; the standalone lab also merges histograms.
type Metric struct {
	Service string
	Status  int
	Count   int64
}

func init() {
	beam.RegisterType(reflect.TypeOf((*Metric)(nil)).Elem())
	beam.RegisterFunction(toKV)
	beam.RegisterFunction(add)
	beam.RegisterFunction(formatResult)
	beam.RegisterFunction(printResult)
}

func toKV(m Metric) (string, int64) {
	classification := "success"
	if m.Status >= 500 {
		classification = "error"
	}
	return m.Service + "|" + classification, m.Count
}

func add(a, b int64) int64 { return a + b }

func formatResult(key string, count int64) string {
	return fmt.Sprintf("%s = %d", key, count)
}

func printResult(key string, count int64) { log.Print(formatResult(key, count)) }

func sampleMetrics() []Metric {
	return []Metric{
		{Service: "checkout", Status: 200, Count: 100},
		{Service: "checkout", Status: 200, Count: 100},
		{Service: "checkout", Status: 500, Count: 10},
		{Service: "payments", Status: 200, Count: 300},
		{Service: "payments", Status: 500, Count: 20},
	}
}

func aggregate(scope beam.Scope, input beam.PCollection) beam.PCollection {
	keyed := beam.ParDo(scope, toKV, input)
	return beam.CombinePerKey(scope, add, keyed)
}

func main() {
	runner := flag.String("runner", "direct", "runner (this local lab enables only direct)")
	flag.Parse()
	beam.Init()
	if *runner != "direct" {
		log.Fatal("this lab enables only --runner=direct; cloud execution is outside its scope")
	}
	pipeline, scope := beam.NewPipelineWithRoot()
	input := beam.CreateList(scope, sampleMetrics())
	combined := aggregate(scope, input)
	// A logging sink has no output PCollection, so use ParDo0, not ParDo.
	beam.ParDo0(scope, printResult, combined)
	if _, err := beam.Run(context.Background(), *runner, pipeline); err != nil {
		log.Fatal(err)
	}
}
