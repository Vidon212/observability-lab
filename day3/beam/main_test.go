package main

import (
	"context"
	"os"
	"testing"

	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/testing/passert"
)

func TestMain(m *testing.M) {
	beam.Init()
	os.Exit(m.Run())
}

// Execute the actual graph, including serialization and CombinePerKey, and
// compare all results without relying on distributed output ordering.
func TestPipelineAggregatesPerKey(t *testing.T) {
	pipeline, scope := beam.NewPipelineWithRoot()
	input := beam.CreateList(scope, sampleMetrics())
	got := beam.ParDo(scope, formatResult, aggregate(scope, input))
	passert.Equals(scope, got,
		"checkout|success = 200", "checkout|error = 10",
		"payments|success = 300", "payments|error = 20")
	if _, err := beam.Run(context.Background(), "direct", pipeline); err != nil {
		t.Fatal(err)
	}
}

func TestDuplicateContribution(t *testing.T) {
	pipeline, scope := beam.NewPipelineWithRoot()
	input := beam.CreateList(scope, []Metric{
		{Service: "checkout", Status: 200, Count: 100},
		{Service: "checkout", Status: 200, Count: 100},
	})
	got := beam.ParDo(scope, formatResult, aggregate(scope, input))
	passert.Equals(scope, got, "checkout|success = 200")
	if _, err := beam.Run(context.Background(), "direct", pipeline); err != nil {
		t.Fatal(err)
	}
}
