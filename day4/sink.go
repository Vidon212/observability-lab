package main

import (
	"fmt"
	"math"
)

type WindowID struct {
	Service    string
	Start, End int64
}

func (p Pane) windowID() WindowID { return WindowID{p.Key.Service, p.Key.Start, p.End} }

// In-memory sink examples, not durable delivery guarantees. Pane identities and
// revisions would need a restart-safe protocol in a real pipeline.
type RevisionSink struct{ Rows map[WindowID]Pane }

func (s *RevisionSink) Apply(p Pane) (bool, error) {
	if p.Mode != "accumulating" || p.Revision == 0 || p.Value < 0 || p.End <= p.Key.Start {
		return false, fmt.Errorf("revision sink requires a valid accumulating pane")
	}
	if old, exists := s.Rows[p.windowID()]; exists {
		if p.Revision < old.Revision {
			return false, nil
		}
		if p.Revision == old.Revision {
			if p.Value != old.Value {
				return false, fmt.Errorf("conflicting values for the same pane revision")
			}
			return false, nil
		}
	}
	if s.Rows == nil {
		s.Rows = make(map[WindowID]Pane)
	}
	s.Rows[p.windowID()] = p
	return true, nil
}

type PaneID struct {
	Window   WindowID
	Revision uint64
}

type AdditiveSink struct {
	Rows map[WindowID]int64
	Seen map[PaneID]int64
}

func (s *AdditiveSink) Apply(p Pane) (bool, error) {
	if p.Mode != "discarding" || p.Revision == 0 || p.Value < 0 || p.End <= p.Key.Start {
		return false, fmt.Errorf("additive sink requires a valid discarding pane")
	}
	id := PaneID{p.windowID(), p.Revision}
	if value, exists := s.Seen[id]; exists {
		if value != p.Value {
			return false, fmt.Errorf("conflicting values for the same pane identity")
		}
		return false, nil
	}
	if p.Value > math.MaxInt64-s.Rows[id.Window] {
		return false, fmt.Errorf("sink count overflows int64")
	}
	if s.Rows == nil {
		s.Rows = make(map[WindowID]int64)
	}
	if s.Seen == nil {
		s.Seen = make(map[PaneID]int64)
	}
	s.Rows[id.Window] += p.Value
	s.Seen[id] = p.Value
	return true, nil
}
