package main

import "fmt"

type Result struct {
	Revision int64
	Count    int64
}

// Sink models an atomic compare-and-replace in a single process. A real sink
// needs a transaction/CAS and a durable, ordered revision issuer per output key.
type Sink map[OutputKey]Result

func (s Sink) Write(key OutputKey, incoming Result) (string, error) {
	if s == nil || key.Service == "" || key.Window < 0 || key.Window%windowSize != 0 || incoming.Revision <= 0 || incoming.Count < 0 {
		return "", fmt.Errorf("invalid destination key, result, or uninitialized sink")
	}
	if existing, found := s[key]; found {
		if incoming.Revision < existing.Revision {
			return "stale", nil
		}
		if incoming.Revision == existing.Revision {
			if incoming.Count != existing.Count {
				return "", fmt.Errorf("conflicting values for the same revision")
			}
			return "duplicate", nil
		}
	}
	s[key] = incoming
	return "stored", nil
}
