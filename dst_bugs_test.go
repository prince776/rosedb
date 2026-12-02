//go:build dstbugs

package rosedb

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"
	"github.com/prince776/go-dst-kit/faults"
)

// syncedSegments: with Sync on, 64 synced puts of 4KB into 64KB segments
// (so the WAL creates new segment files as it goes), then a power loss.
// Every put returned after its fsync, so every one must survive (D1).
func syncedSegments(h *dsttest.Harness) {
	const n = 64
	written := 0
	checked, lost := false, 0
	var mach *dsttest.Host
	mach = h.Host("db", func(w *dst.World) {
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
		return dsttest.Sweep(t, dsttest.Options{Seeds: 40, KeepGoing: true, DeterminismChecks: -1, FaultPhase: time.Second, RecoveryPhase: time.Second}, syncedSegments)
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
	var mach *dsttest.Host
	mach = h.Host("db", func(w *dst.World) {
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
		return dsttest.Sweep(t, dsttest.Options{Seeds: 40, KeepGoing: true, DeterminismChecks: -1, FaultPhase: time.Second, RecoveryPhase: time.Second}, mergedPowerLoss)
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
const knownFixes = "segment-dir-sync,merge-sync,truncate-torn-tail,iterator-merge-safe,close-waits-merge,bytes-per-sync,merge-unfinished-discarded,merge-dir-remove-safe,merge-install-idempotent"

// TestDSTContractFixed: the contract with no faults but a final power
// loss after the quiet run, with the known fixes on.
func TestDSTContractFixed(t *testing.T) {
	t.Setenv("DSTFIX", knownFixes)
	dsttest.Run(t, contractOpts(fault.Mix{}), func(h *dsttest.Harness) {
		contract(h, scenario{finalPowerLoss: true})
	})
}

// TestDSTCrashesFixed: power-loss crashes (unsynced data lost, the first
// lost write of a file torn), power loss inside I/O calls, harsh or
// ordered write-back; with the known fixes on.
func TestDSTCrashesFixed(t *testing.T) {
	t.Setenv("DSTFIX", knownFixes)
	dsttest.Run(t, contractOpts(fault.Enable("host.power-loss", "points.latency").Enable(faults.Disk()...)), func(h *dsttest.Harness) {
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
	var mach *dsttest.Host
	mach = h.Host("db", func(w *dst.World) {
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
		return dsttest.Sweep(t, dsttest.Options{Seeds: 100, Faults: fault.Enable(faults.Disk()...), KeepGoing: true, DeterminismChecks: -1, FaultPhase: time.Second, RecoveryPhase: time.Second}, tornTail)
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

// scanDuringMerge: 8 keys that always exist (overwritten, never deleted),
// a merger running Merge(true) over and over, and a scanner: every scan
// must yield all 8 keys, without error (C2).
func scanDuringMerge(h *dsttest.Harness) {
	const keys = 8
	h.Host("db", func(w *dst.World) {
		opts := DefaultOptions
		opts.World, opts.DirPath, opts.SegmentSize = w, "db", 64*KB
		db, err := Open(opts)
		if err != nil {
			h.Failf("open: %v", err)
			return
		}
		put := func(k, n int) {
			if err := db.Put([]byte(fmt.Sprintf("key%d", k)), make([]byte, 512+n%7)); err != nil {
				h.Failf("put: %v", err)
			}
		}
		for k := range keys {
			put(k, 0)
		}
		var wg dst.WaitGroup
		wg.Add(3)
		w.Go(func() { // writer
			defer wg.Done()
			for n := 0; h.Phase() == dsttest.Faulty; n++ {
				put(n%keys, n)
				w.Sleep(time.Millisecond)
			}
		})
		w.Go(func() { // merger
			defer wg.Done()
			for h.Phase() == dsttest.Faulty {
				if err := db.Merge(true); err != nil && !errors.Is(err, ErrMergeRunning) {
					h.Failf("merge: %v", err)
				}
				w.Sleep(5 * time.Millisecond)
			}
		})
		w.Go(func() { // scanner
			defer wg.Done()
			for h.Phase() == dsttest.Faulty {
				it := db.NewIterator(DefaultIteratorOptions)
				n := 0
				for ; it.Valid(); it.Next() {
					n++
				}
				err := it.Err()
				it.Close()
				switch {
				case err != nil:
					h.Failf("a scan during a merge failed: %v", err)
				case n != keys:
					h.Failf("a scan during a merge yielded %d keys of %d", n, keys)
				}
				w.Sleep(time.Millisecond)
			}
		})
		wg.Wait()
	})
}

// TestIteratorDuringMerge shows finding 4 (DST.md): NewIterator takes no
// lock, so an iterator made while Merge(true) reloads the index sees part
// of it (keys silently missing), and one made earlier keeps positions in
// segments the merge removes (it fails). Correct rosedb fails some seeds;
// with the candidate fix (clone the index, and read each key's current
// position, under db.mu) none.
func TestIteratorDuringMerge(t *testing.T) {
	sweep := func() dsttest.Report {
		return dsttest.Sweep(t, dsttest.Options{Seeds: 40, KeepGoing: true, DeterminismChecks: -1, FaultPhase: 2 * time.Second, RecoveryPhase: time.Second}, scanDuringMerge)
	}
	t.Setenv("DSTFIX", "segment-dir-sync,merge-sync,truncate-torn-tail")
	rep := sweep()
	if len(rep.Failed) == 0 {
		t.Errorf("upstream iterators: no seed of %d failed", rep.Runs)
	} else {
		kinds := map[string]int{}
		for _, f := range rep.Failed {
			msg := f.Err.Error()
			if strings.Contains(msg, "yielded") {
				kinds["keys missing"]++
			} else {
				kinds["scan failed"]++
			}
		}
		t.Logf("upstream iterators: %d of %d seeds failed %v; first: %v", len(rep.Failed), rep.Runs, kinds, rep.Failed[0].Err)
	}
	t.Setenv("DSTFIX", "segment-dir-sync,merge-sync,truncate-torn-tail,iterator-merge-safe")
	if rep := sweep(); len(rep.Failed) > 0 {
		t.Errorf("with the fix: %d of %d seeds failed; first: %v", len(rep.Failed), rep.Runs, rep.Failed[0].Err)
	} else {
		t.Logf("with the fix: all %d seeds pass", rep.Runs)
	}
}

// TestDSTKillsFixed: power-loss crashes and process kills mixed, with disk
// faults; with the known fixes on.
func TestDSTKillsFixed(t *testing.T) {
	t.Setenv("DSTFIX", knownFixes)
	dsttest.Run(t, contractOpts(fault.Enable("host.crash", "points.latency").Enable(faults.Disk()...)), func(h *dsttest.Harness) {
		contract(h, scenario{finalPowerLoss: true}, "restarted after a crash", "restarted after a kill")
	})
}

// closeDuringMerge: 16 keys written with Sync, then cycles of a Merge (with
// and without reopen) racing a Close and an Open, as AutoMerge's cron
// does, with a writer putting other keys so the merger may wait for db.mu. After every reopen each key must read as written. A merge may fail
// (the database closed under it); none may lose data. Merge errors other
// than ErrDBClosed and ErrMergeRunning are noted ("odd merge error": the
// run may run in a worker, so it reports through the harness).
func closeDuringMerge() func(h *dsttest.Harness) {
	return func(h *dsttest.Harness) {
		const keys = 16
		h.Host("db", func(w *dst.World) {
			r := w.Rand()
			opts := DefaultOptions
			opts.World, opts.DirPath, opts.SegmentSize, opts.Sync = w, "db", 16*KB, true
			db, err := Open(opts)
			if err != nil {
				h.Failf("open: %v", err)
				return
			}
			for k := range keys {
				if err := db.Put([]byte(fmt.Sprintf("key%02d", k)), make([]byte, 900+k)); err != nil {
					h.Failf("put: %v", err)
					return
				}
			}
			for cycle := 0; h.Phase() == dsttest.Faulty; cycle++ {
				old := db
				var wg dst.WaitGroup
				wg.Add(2)
				w.Go(func() { // a writer, so the merger waits for db.mu
					defer wg.Done()
					for n := 0; ; n++ {
						if err := old.Put([]byte(fmt.Sprintf("extra%d", n%8)), make([]byte, 100)); err != nil {
							if !errors.Is(err, ErrDBClosed) {
								h.Failf("put: %v", err)
							}
							return
						}
					}
				})
				w.Go(func() {
					defer wg.Done()
					err := old.Merge(r.IntN(2) == 0)
					if err != nil && !errors.Is(err, ErrDBClosed) && !errors.Is(err, ErrMergeRunning) {
						h.Note("odd merge error", err.Error())
					}
				})
				w.Sleep(time.Duration(r.IntN(2000)) * time.Microsecond)
				if err := old.Close(); err != nil {
					h.Failf("close: %v", err)
					return
				}
				if db, err = Open(opts); err != nil {
					h.Failf("cycle %d: open after a close during a merge: %v", cycle, err)
					return
				}
				wg.Wait()
				for k := range keys {
					v, err := db.Get([]byte(fmt.Sprintf("key%02d", k)))
					if err != nil || len(v) != 900+k {
						h.Failf("cycle %d: after a close during a merge, key%02d: %d bytes, %v", cycle, k, len(v), err)
						return
					}
				}
			}
			db.Close()
		})
	}
}

// TestCloseDuringMerge shows finding 5 (DST.md): Close checks for a running
// merge without db.mu, so a merge can start in between; wal.Close drops the
// segment list, the merge reads nothing, marks an empty merge finished,
// and the next Open installs it over every merged segment. Correct rosedb
// loses data on some seeds; with the candidate fix (check under db.mu;
// Merge(true) doesn't install on a closed database) none.
func TestCloseDuringMerge(t *testing.T) {
	sweep := func() (dsttest.Report, int) {
		// The writer puts without pause, and a seed's fsync can draw a few
		// µs: such a seed takes more than the default 10M steps to
		// finish its 3s (seed 1 with the fix: 13.8M), and hit that limit
		// rather than any bug. The limit changes no choice.
		rep := dsttest.Sweep(t, dsttest.Options{Seeds: 40, KeepGoing: true, DeterminismChecks: -1, FaultPhase: 2 * time.Second, RecoveryPhase: time.Second, MaxSteps: 40_000_000}, closeDuringMerge())
		return rep, len(rep.Notes("odd merge error"))
	}
	// Both sweeps first, then the checks (dsttest.Runner).
	t.Setenv("DSTFIX", "segment-dir-sync,merge-sync,truncate-torn-tail,iterator-merge-safe")
	rep, odd := sweep()
	t.Setenv("DSTFIX", "segment-dir-sync,merge-sync,truncate-torn-tail,iterator-merge-safe,close-waits-merge")
	fixed, fixedOdd := sweep()
	if len(rep.Failed) == 0 {
		t.Errorf("upstream Close: no seed of %d lost data", rep.Runs)
	} else {
		t.Logf("upstream Close: %d of %d seeds failed (%d other merge errors); first: %v", len(rep.Failed), rep.Runs, odd, rep.Failed[0].Err)
	}
	rep, odd = fixed, fixedOdd
	if len(rep.Failed) > 0 || odd > 0 {
		t.Errorf("with the fix: %d of %d seeds failed, %d other merge errors; first: %v", len(rep.Failed), rep.Runs, odd, rep.Failed)
	} else {
		t.Logf("with the fix: all %d seeds pass", rep.Runs)
	}
}

// bytesPerSyncPuts: 64 puts of 1KB with Sync off and BytesPerSync 4KB, then
// a power loss. BytesPerSync promises an fsync after each 4KB written, so
// at most the puts since the last of those (fewer than 4KB of them) may be
// lost: every put but the last 4 must survive (D4).
func bytesPerSyncPuts(h *dsttest.Harness) {
	const n, slack = 64, 4
	written := 0
	checked, kept := false, 0
	var mach *dsttest.Host
	mach = h.Host("db", func(w *dst.World) {
		opts := DefaultOptions
		opts.World, opts.DirPath, opts.SegmentSize = w, "db", 1024*KB
		opts.Sync, opts.BytesPerSync = false, 4*KB
		db, err := Open(opts)
		if err != nil {
			h.Failf("open: %v", err)
			return
		}
		if written == n { // after the power loss
			for i := range n - slack {
				if _, err := db.Get([]byte(fmt.Sprintf("key%03d", i))); err == nil {
					kept++
				} else if !errors.Is(err, ErrKeyNotFound) {
					h.Failf("get: %v", err)
				}
			}
			checked = true
			return
		}
		for i := range n {
			if err := db.Put([]byte(fmt.Sprintf("key%03d", i)), make([]byte, KB)); err != nil {
				h.Failf("put: %v", err)
				return
			}
			written++
		}
	})
	h.Final("BytesPerSync bounds what a power loss takes", func(w *dst.World) error {
		if written != n {
			return fmt.Errorf("only %d puts were written", written)
		}
		mach.Crash()
		mach.Restart()
		for !checked {
			w.Sleep(10 * time.Millisecond)
		}
		if kept < n-slack {
			return fmt.Errorf("a power loss kept %d of the first %d puts; BytesPerSync=4KB owed all", kept, n-slack)
		}
		return nil
	})
}

// TestBytesPerSync shows finding 6 (DST.md): BytesPerSync does nothing.
// Every write is a batch, written with wal.WriteAll, which doesn't apply
// it; so with Sync off nothing is synced until a rotation or DB.Sync.
// Correct rosedb loses puts BytesPerSync owed on some seeds; with the
// candidate fix (count the batch's bytes in Commit) none.
func TestBytesPerSync(t *testing.T) {
	sweep := func() dsttest.Report {
		return dsttest.Sweep(t, dsttest.Options{Seeds: 40, KeepGoing: true, DeterminismChecks: -1, FaultPhase: time.Second, RecoveryPhase: time.Second}, bytesPerSyncPuts)
	}
	t.Setenv("DSTFIX", "segment-dir-sync,merge-sync,truncate-torn-tail,iterator-merge-safe,close-waits-merge")
	rep := sweep()
	if len(rep.Failed) == 0 {
		t.Errorf("upstream BytesPerSync: no seed of %d lost an owed put", rep.Runs)
	} else {
		t.Logf("upstream BytesPerSync: %d of %d seeds lost owed puts; first: %v", len(rep.Failed), rep.Runs, rep.Failed[0].Err)
	}
	t.Setenv("DSTFIX", "segment-dir-sync,merge-sync,truncate-torn-tail,iterator-merge-safe,close-waits-merge,bytes-per-sync")
	if rep := sweep(); len(rep.Failed) > 0 {
		t.Errorf("with the fix: %d of %d seeds failed; first: %v", len(rep.Failed), rep.Runs, rep.Failed[0].Err)
	} else {
		t.Logf("with the fix: all %d seeds pass", rep.Runs)
	}
}

// killDuringMerge: 12 keys overwritten (synced) and merged over and over,
// under process kills: the disk keeps everything, so after each restart
// every key must read its last acknowledged value; a kill can only leave
// a merge unfinished.
func killDuringMerge(h *dsttest.Harness) {
	const keys = 12
	last := map[int]int{}     // key -> last acknowledged version
	inflight := [2]int{-1, 0} // the put a kill may interrupt: key, version
	h.Host("db", func(w *dst.World) {
		r := w.Rand()
		opts := DefaultOptions
		opts.World, opts.DirPath, opts.SegmentSize, opts.Sync = w, "db", 16*KB, true
		db, err := Open(opts)
		if err != nil {
			h.Failf("open after a kill: %v", err)
			return
		}
		for k, v := range last {
			got, err := db.Get([]byte(fmt.Sprintf("key%02d", k)))
			want := fmt.Sprintf("v%06d", v)
			ok := err == nil && bytes.HasPrefix(got, []byte(want))
			if k == inflight[0] { // the interrupted put may have landed
				ok = ok || err == nil && bytes.HasPrefix(got, []byte(fmt.Sprintf("v%06d", inflight[1])))
			}
			if !ok {
				h.Failf("after a kill, key%02d: %.8q, %v; want %s", k, got, err, want)
				return
			}
		}
		h.Sometimes("restarted after a kill")
		for n := 0; h.Phase() == dsttest.Faulty; n++ {
			for range 4 {
				k, v := r.IntN(keys), n*10+r.IntN(10)
				inflight = [2]int{k, v}
				if err := db.Put([]byte(fmt.Sprintf("key%02d", k)), append([]byte(fmt.Sprintf("v%06d", v)), make([]byte, 600)...)); err != nil {
					h.Failf("put: %v", err)
					return
				}
				last[k] = v
				inflight[0] = -1
			}
			if err := db.Merge(r.IntN(2) == 0); err != nil {
				h.Failf("merge: %v", err)
				return
			}
			w.Sleep(time.Duration(r.IntN(3000)) * time.Microsecond)
		}
	})
}

// TestUnfinishedMergeHint shows finding 7 (DST.md): Open installs the hint
// file of a merge that didn't finish over the live one, so a kill during a
// merge loses keys (or points them at the wrong bytes). Correct rosedb
// fails some seeds; with the candidate fix (an unfinished merge is
// discarded whole) none.
func TestUnfinishedMergeHint(t *testing.T) {
	sweep := func() dsttest.Report {
		return dsttest.Sweep(t, dsttest.Options{Seeds: 40, KeepGoing: true, DeterminismChecks: -1, FaultPhase: 3 * time.Second, RecoveryPhase: time.Second, Faults: fault.Enable("process.kill", "points.latency")}, killDuringMerge)
	}
	t.Setenv("DSTFIX", "segment-dir-sync,merge-sync,truncate-torn-tail,iterator-merge-safe,close-waits-merge,bytes-per-sync")
	rep := sweep()
	if len(rep.Failed) == 0 {
		t.Errorf("upstream Open: no seed of %d failed", rep.Runs)
	} else {
		kinds := map[string]int{}
		for _, f := range rep.Failed {
			kinds[checkLabel(f.Err.Error())]++
		}
		t.Logf("upstream Open: %d of %d seeds failed %v; first: %v", len(rep.Failed), rep.Runs, kinds, firstLine(rep.Failed[0].Err.Error()))
	}
	t.Setenv("DSTFIX", "segment-dir-sync,merge-sync,truncate-torn-tail,iterator-merge-safe,close-waits-merge,bytes-per-sync,merge-unfinished-discarded")
	if rep := sweep(); len(rep.Failed) > 0 {
		t.Errorf("with the fix: %d of %d seeds failed; first: %v", len(rep.Failed), rep.Runs, rep.Failed[0].Err)
	} else {
		t.Logf("with the fix: all %d seeds pass", rep.Runs)
	}
}

// TestDSTDiskErrors: full disks and EIO (disk.full and disk.errors) with crashes
// and the usual disk faults, every known fix on. The harness retries
// Open on disk errors, lets reads, scans and merges fail with them,
// treats a failed append as not applied, and stops writing after a failed
// synced commit (see run's write).
func TestDSTDiskErrors(t *testing.T) {
	t.Setenv("DSTFIX", knownFixes)
	dsttest.Run(t, contractOpts(fault.Enable("host.power-loss", "disk.full", "disk.errors", "points.latency").Enable(faults.Disk()...)), func(h *dsttest.Harness) {
		contract(h, scenario{finalPowerLoss: true}, "restarted after a crash")
	})
}
