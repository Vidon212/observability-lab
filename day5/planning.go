package main

import (
	"fmt"
	"math"
)

// Recovery uses equivalent input points/sec, not aggregated sink records/sec.
// A positive backlog cannot drain when recovery capacity <= continuing input.
func Recovery(input, degraded, incidentSeconds, recovery float64) (backlog, drainSeconds float64, err error) {
	for _, value := range []float64{input, degraded, incidentSeconds, recovery} {
		if value < 0 || math.IsNaN(value) || math.IsInf(value, 0) {
			return 0, 0, fmt.Errorf("rates and duration must be finite and nonnegative")
		}
	}
	backlog = math.Max(0, input-degraded) * incidentSeconds
	if math.IsInf(backlog, 0) {
		return 0, 0, fmt.Errorf("backlog overflow")
	}
	if backlog == 0 {
		return 0, 0, nil
	}
	if recovery <= input {
		return backlog, math.Inf(1), nil
	}
	return backlog, backlog / (recovery - input), nil
}
