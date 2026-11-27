//go:build dstbugs

package rosedb

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// syncedSegments: with Sync on, 64 synced puts of 4KB into 64KB segments
// (so the WAL creates new segment files as it goes), then a power loss.
// Every put returned after its fsync, so every one must survive (D1).
func syncedSegments(h *dsttest.Harness) {
	const n = 64
	written := 0
	checked, lost := false, 0
	var mach *dsttest.Machine
	mach = h.Machine("db", func(w *dst.World) {
		opts := DefaultOptions
		opts.World, opts.DirPath, opts.Sync, opts.SegmentSize = w, "db", true, 64*KB
		db, err := Open(opts)
		if err != nil {
			h.Failf("open: %v", err)
			return
		}
		if written == n { // after the power loss
			for i := range n {
				if _, err := db.Get([]byte(fmt.Sprintf("key%03d", i))); errors.Is(err, ErrKeyNotFound) {
					lost++
				} else if err != nil {
					h.Failf("get: %v", err)
				}
			}
			checked = true
			return
		}
		for i := range n {
			if err := db.Put([]byte(fmt.Sprintf("key%03d", i)), make([]byte, 4*KB)); err != nil {
				h.Failf("put: %v", err)
				return
			}
			written++
		}
	})
	h.Final("every synced put survives a power loss", func(w *dst.World) error {
		if written != n {
			return fmt.Errorf("only %d puts were written", written)
		}
		mach.Crash()
		mach.Restart()
		for !checked {
			w.Sleep(10 * time.Millisecond)
		}
		if lost > 0 {
			return fmt.Errorf("%d of %d synced puts lost to a power loss", lost, n)
		}
		return nil
	})
}

// TestNewSegmentDirSync shows finding 1 (DST.md): a new segment file's
// directory entry is never fsynced, so a power loss can remove the file
// and every synced write in it. Correct rosedb loses synced puts on some
// seeds (harsh write-back: half of them); with the candidate fix (the WAL
// syncs the directory when it creates a segment) none.
func TestNewSegmentDirSync(t *testing.T) {
	sweep := func() dsttest.Report {
		return dsttest.Sweep(dsttest.Options{Seeds: 40, KeepGoing: true, DeterminismChecks: -1, FaultPhase: time.Second, RecoveryPhase: time.Second}, syncedSegments)
	}
	t.Setenv("DSTFIX", "")
	rep := sweep()
	if len(rep.Failed) == 0 {
		t.Errorf("upstream rosedb: no seed of %d lost a synced put", rep.Runs)
	} else {
		t.Logf("upstream rosedb: %d of %d seeds lost synced puts; first: %v", len(rep.Failed), rep.Runs, rep.Failed[0].Err)
	}
	t.Setenv("DSTFIX", "segment-dir-sync")
	if rep := sweep(); len(rep.Failed) > 0 {
		t.Errorf("with the fix: %d of %d seeds failed; first: %v", len(rep.Failed), rep.Runs, rep.Failed[0].Err)
	} else {
		t.Logf("with the fix: all %d seeds keep every synced put", rep.Runs)
	}
}
