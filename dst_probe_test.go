package rosedb

import (
	"github.com/prince776/go-dst-kit/dsttest"
)

// probe is what guided exploration sees of a run (go-dst-kit PLAN.md
// E): rosedb's situations as markers, an abstract state, and progress
// quantities. Chosen from how rosedb works, not from the planted bugs.
//
// The abstract state: the merge's phase (none, rotated, output written,
// finished and awaiting install, installing), whether the active segment
// holds unsynced acknowledged writes (a roll syncs the old one), the
// active segment's distance from the last merge's (capped), how many
// acknowledged writes a power loss may take (bucketed), and how many
// times the machine has restarted (capped). Progress: those writes, and
// the segments written since the last finished merge. The runner adds
// the crash-outcome markers ("a crash lost an unsynced write", ...).
type probe struct {
	h *dsttest.Harness
	m *model

	phase      int    // the merge's phase
	boots      int    // incarnations of the machine so far
	opsAtRoll  int    // len(m.ops) when the active segment last changed
	segment    uint32 // the active segment, as the writer last saw it
	mergedAt   uint32 // the active segment when the last merge finished
	sinceMerge int64
}

func newProbe(h *dsttest.Harness, m *model) *probe {
	p := &probe{h: h, m: m}
	h.State(p.state)
	h.Progress("acknowledged writes a power loss may take", func() int64 { return int64(len(p.m.ops) - p.m.durable) })
	h.Progress("segments since the last merge", func() int64 { return p.sinceMerge })
	return p
}

// mark is Options.mark: a marker, and the merge's phase.
func (p *probe) mark(name string) {
	p.h.Sometimes(name)
	switch name {
	case "merge: rotated the active segment":
		p.phase = 1
	case "merge: output written":
		p.phase = 2
	case "merge: finished":
		p.phase, p.mergedAt = 3, p.segment
	case "install: started":
		p.phase = 4
	case "install: done", "install: discarded an unfinished merge":
		p.phase = 0
	}
}

// wrote is the writer's report after each step.
func (p *probe) wrote(segment uint32) {
	if segment != p.segment {
		p.opsAtRoll = len(p.m.ops)
	}
	p.segment = segment
	if p.mergedAt > 0 && segment > p.mergedAt {
		p.sinceMerge = int64(segment - p.mergedAt)
	}
}

func (p *probe) state() uint64 {
	unsynced := len(p.m.ops) - p.m.durable
	bucket := 0
	switch {
	case unsynced >= 16:
		bucket = 3
	case unsynced >= 4:
		bucket = 2
	case unsynced >= 1:
		bucket = 1
	}
	dirty := uint64(0) // the active segment holds unsynced acknowledged writes
	if len(p.m.ops) > max(p.m.durable, p.opsAtRoll) {
		dirty = 1
	}
	return uint64(p.phase) | dirty<<3 | uint64(min(p.sinceMerge, 4))<<4 | uint64(bucket)<<8 | uint64(min(p.boots, 4))<<12
}

// booted is the machine's report at each boot.
func (p *probe) booted() {
	p.boots++
	p.opsAtRoll = len(p.m.ops) // Open's segment is new to the writer
}
