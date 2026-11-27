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

// mergedPowerLoss: with Sync on, synced puts (overwriting a few keys, so
// merge has garbage to drop), Merge(true), DB.Sync, then a power loss.
// Open must succeed (R1) and every key read its last synced value (D1,
// M2).
func mergedPowerLoss(h *dsttest.Harness) {
	const keys, puts = 16, 96
	done, checked := false, false
	var bad error
	var mach *dsttest.Machine
	mach = h.Machine("db", func(w *dst.World) {
		opts := DefaultOptions
		opts.World, opts.DirPath, opts.Sync, opts.SegmentSize = w, "db", true, 64*KB
		db, err := Open(opts)
		if done { // after the power loss
			switch {
			case err != nil:
				bad = fmt.Errorf("R1: Open after a power loss following a merge: %v", err)
			default:
				for k := range keys {
					v, err := db.Get([]byte(fmt.Sprintf("key%02d", k)))
					if err != nil || len(v) != 4*KB || v[0] != byte(lastPut(k, keys, puts)) {
						bad = fmt.Errorf("key%02d after a merge and a power loss: %d bytes, err %v", k, len(v), err)
						break
					}
				}
			}
			checked = true
			return
		}
		if err != nil {
			h.Failf("open: %v", err)
			return
		}
		for i := range puts {
			v := make([]byte, 4*KB)
			v[0] = byte(i)
			if err := db.Put([]byte(fmt.Sprintf("key%02d", i%keys)), v); err != nil {
				h.Failf("put: %v", err)
				return
			}
		}
		if err := db.Merge(true); err != nil {
			h.Failf("merge: %v", err)
			return
		}
		if err := db.Sync(); err != nil {
			h.Failf("sync: %v", err)
			return
		}
		done = true
	})
	h.Final("a merge's output survives a power loss", func(w *dst.World) error {
		if !done {
			return errors.New("the workload never finished")
		}
		mach.Crash()
		mach.Restart()
		for !checked {
			w.Sleep(10 * time.Millisecond)
		}
		return bad
	})
}

// lastPut is the index of the last put to key k (put i writes key i%keys).
func lastPut(k, keys, puts int) int {
	for i := puts - 1; i >= 0; i-- {
		if i%keys == k {
			return i
		}
	}
	return -1
}

// TestMergeOutputDurable shows finding 2 (DST.md): Merge writes its output
// (data, hint, merge-finished marker) without fsyncing it, and the reopen
// installs it over the synced originals, so a power loss after a merge
// can make Open fail or lose synced data. With finding 1 fixed (so new
// segments are durable), correct rosedb fails some seeds; with the
// candidate fix (sync the merge output before marking it finished, and
// the directory after installing it) none.
func TestMergeOutputDurable(t *testing.T) {
	sweep := func() dsttest.Report {
		return dsttest.Sweep(dsttest.Options{Seeds: 40, KeepGoing: true, DeterminismChecks: -1, FaultPhase: time.Second, RecoveryPhase: time.Second}, mergedPowerLoss)
	}
	t.Setenv("DSTFIX", "segment-dir-sync")
	rep := sweep()
	if len(rep.Failed) == 0 {
		t.Errorf("upstream merge (finding 1 fixed): no seed of %d failed", rep.Runs)
	} else {
		t.Logf("upstream merge (finding 1 fixed): %d of %d seeds failed; first: %v", len(rep.Failed), rep.Runs, rep.Failed[0].Err)
	}
	t.Setenv("DSTFIX", "segment-dir-sync,merge-sync")
	if rep := sweep(); len(rep.Failed) > 0 {
		t.Errorf("with the fix: %d of %d seeds failed; first: %v", len(rep.Failed), rep.Runs, rep.Failed[0].Err)
	} else {
		t.Logf("with the fix: all %d seeds pass", rep.Runs)
	}
}

// knownFixes are the candidate fixes of the findings so far (DST.md
// section 12): the sweeps run with them on so a known bug doesn't hide
// what's behind it.
const knownFixes = "segment-dir-sync,merge-sync,truncate-torn-tail"

// TestDSTContractFixed: the contract with no faults but a final power
// loss after the quiet run, with the known fixes on.
func TestDSTContractFixed(t *testing.T) {
	t.Setenv("DSTFIX", knownFixes)
	dsttest.Run(t, contractOpts(dsttest.Faults{}), func(h *dsttest.Harness) {
		contract(h, scenario{finalPowerLoss: true})
	})
}

// TestDSTCrashesFixed: power-loss crashes (unsynced data lost, the first
// lost write of a file torn), power loss inside I/O calls, harsh or
// ordered write-back; with the known fixes on.
func TestDSTCrashesFixed(t *testing.T) {
	t.Setenv("DSTFIX", knownFixes)
	dsttest.Run(t, contractOpts(dsttest.Faults{Crash: true, Disk: true}), func(h *dsttest.Harness) {
		contract(h, scenario{finalPowerLoss: true}, "restarted after a crash")
	})
}

// tornTail: Sync off, 40 puts of 2KB, DB.Sync after the first 10, then a
// power loss, which may tear the first unsynced write (the disk's torn
// write rate is drawn per seed). Open must succeed (R1) and hold a prefix
// of the puts, at least the 10 synced (D2, D3).
func tornTail(h *dsttest.Harness) {
	const n, synced = 40, 10
	done, checked := false, false
	var bad error
	var mach *dsttest.Machine
	mach = h.Machine("db", func(w *dst.World) {
		opts := DefaultOptions
		opts.World, opts.DirPath, opts.SegmentSize = w, "db", 1*MB
		db, err := Open(opts)
		if done {
			if err != nil {
				bad = fmt.Errorf("R1: Open after a power loss: %v", err)
			} else {
				last := -1
				for i := range n {
					_, err := db.Get([]byte(fmt.Sprintf("key%02d", i)))
					switch {
					case err == nil && last == i-1:
						last = i
					case err == nil:
						bad = fmt.Errorf("D2: key%02d survived but key%02d didn't", i, last+1)
					case !errors.Is(err, ErrKeyNotFound):
						bad = fmt.Errorf("get key%02d: %v", i, err)
					}
				}
				if bad == nil && last < synced-1 {
					bad = fmt.Errorf("D3: only %d puts survived; %d were synced", last+1, synced)
				}
			}
			checked = true
			return
		}
		if err != nil {
			h.Failf("open: %v", err)
			return
		}
		for i := range n {
			if err := db.Put([]byte(fmt.Sprintf("key%02d", i)), make([]byte, 2*KB)); err != nil {
				h.Failf("put: %v", err)
				return
			}
			if i == synced-1 {
				if err := db.Sync(); err != nil {
					h.Failf("sync: %v", err)
					return
				}
			}
		}
		done = true
	})
	h.Final("a torn write at the tail doesn't stop Open", func(w *dst.World) error {
		if !done {
			return errors.New("the workload never finished")
		}
		mach.Crash()
		mach.Restart()
		for !checked {
			w.Sleep(10 * time.Millisecond)
		}
		return bad
	})
}

// TestTornTailOpens shows finding 3 (DST.md): a power loss that tears the
// last write leaves a partial chunk at the end of the active segment, and
// Open fails on its CRC instead of dropping it. Correct rosedb fails the
// seeds whose crash tears a write; with the candidate fix (recovery
// truncates the active segment at a torn chunk) none.
func TestTornTailOpens(t *testing.T) {
	sweep := func() dsttest.Report {
		return dsttest.Sweep(dsttest.Options{Seeds: 100, Faults: dsttest.Faults{Disk: true}, KeepGoing: true, DeterminismChecks: -1, FaultPhase: time.Second, RecoveryPhase: time.Second}, tornTail)
	}
	t.Setenv("DSTFIX", "segment-dir-sync,merge-sync")
	rep := sweep()
	torn := rep.Coverage["disk tore a write"]
	if len(rep.Failed) == 0 {
		t.Errorf("upstream: no seed of %d failed (%d tore a write)", rep.Runs, torn)
	} else {
		t.Logf("upstream: %d of %d seeds failed (%d tore a write); first: %v", len(rep.Failed), rep.Runs, torn, rep.Failed[0].Err)
	}
	t.Setenv("DSTFIX", "segment-dir-sync,merge-sync,truncate-torn-tail")
	if rep := sweep(); len(rep.Failed) > 0 {
		t.Errorf("with the fix: %d of %d seeds failed; first: %v", len(rep.Failed), rep.Runs, rep.Failed[0].Err)
	} else {
		t.Logf("with the fix: all %d seeds pass (%d tore a write)", rep.Runs, rep.Coverage["disk tore a write"])
	}
}
