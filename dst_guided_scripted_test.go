//go:build dstbugs

package rosedb

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"
	"github.com/prince776/go-dst-kit/faults"
	"github.com/rosedblabs/wal"
)

// Scripted cases: each plant's chain of events played on purpose, with
// no random faults, so the check meant for it is seen to catch it (and
// the same script passes with no plant).

// script runs fn as the workload against an idle machine "db" whose
// World fn uses directly (it may crash and restart it); fn's error fails
// the run.
func script(t *testing.T, plant string, fn func(h *dsttest.Harness, m *dsttest.Machine) error) error {
	return scriptSeed(t, 1, plant, fn)
}

// scriptSeed is script on seed seed: what a crash keeps of unsynced
// writes is the seed's choice.
func scriptSeed(t *testing.T, seed uint64, plant string, fn func(h *dsttest.Harness, m *dsttest.Machine) error) error {
	t.Helper()
	return scriptFixes(t, seed, guidedFixes, plant, fn)
}

// scriptFixes is scriptSeed with the fixes on.
func scriptFixes(t *testing.T, seed uint64, fixes, plant string, fn func(h *dsttest.Harness, m *dsttest.Machine) error) error {
	t.Helper()
	return scriptOn(t, seed, dsttest.Options{}, fixes, plant, fn)
}

// scriptOn is scriptFixes with opts (its faults set what the disk does
// at a crash).
func scriptOn(t *testing.T, seed uint64, opts dsttest.Options, fixes, plant string, fn func(h *dsttest.Harness, m *dsttest.Machine) error) error {
	t.Helper()
	t.Setenv("DSTFIX", fixes)
	t.Setenv("DSTBUG", plant)
	r := dsttest.RunSeed(seed, opts, func(h *dsttest.Harness) {
		m := h.Machine("db", func(w *dst.World) {})
		h.Go(func(w *dst.World) {
			if err := fn(h, m); err != nil {
				h.Fail(err)
			}
		})
	}, nil)
	return r.Err
}

func scriptOpts(w *dst.World, segment int64, sync bool) Options {
	o := DefaultOptions
	o.World, o.DirPath, o.SegmentSize, o.Sync = w, "db", segment, sync
	return o
}

func value(k, size int) []byte { return []byte(fmt.Sprintf("k%02d/%0*d", k, size, k)) }

// expectKeys reads keys 0..n-1 and wants each (want: nil for absent).
func expectKeys(db *DB, want map[int][]byte) error {
	for k, v := range want {
		got, err := db.Get(dstKey(k))
		switch {
		case v == nil && errors.Is(err, ErrKeyNotFound):
		case err != nil:
			return fmt.Errorf("C1: get k%02d: %v (want %d bytes)", k, err, len(v))
		case string(got) != string(v):
			return fmt.Errorf("C1: k%02d reads %d bytes, want %d", k, len(got), len(v))
		}
	}
	return nil
}

func checkScripted(t *testing.T, plant, want string, fn func(h *dsttest.Harness, m *dsttest.Machine) error) {
	t.Helper()
	if err := script(t, "", fn); err != nil {
		t.Fatalf("with no plant the script fails: %v", err)
	}
	err := script(t, plant, fn)
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("with %s: %v, want an error containing %q", plant, err, want)
	}
	t.Logf("%s: %v", plant, err)
}

// install-last-not-idempotent: a finished merge, its install interrupted
// after the last segment moved (MERGEFIN and HINT not yet), then Open.
func TestScriptedInstallInterrupted(t *testing.T) {
	checkScripted(t, "install-last-not-idempotent", "C1: get", func(h *dsttest.Harness, m *dsttest.Machine) error {
		w := m.World()
		db, err := Open(scriptOpts(w, 64*KB, true))
		if err != nil {
			return err
		}
		want := map[int][]byte{}
		for k := range 12 {
			want[k] = value(k, 8*KB)
			if err := db.Put(dstKey(k), want[k]); err != nil {
				return err
			}
		}
		if err := db.Merge(false); err != nil {
			return err
		}
		if err := db.Close(); err != nil {
			return err
		}
		// The install of loadMergeFiles, cut short after its last rename.
		fsys := w.FS()
		fin, err := getMergeFinSegmentId(fsys, mergeDirPath("db"))
		if err != nil || fin == 0 {
			return fmt.Errorf("no finished merge: %d, %v", fin, err)
		}
		for id := uint32(1); id <= fin; id++ {
			src, dst := walSegment(mergeDirPath("db"), id), walSegment("db", id)
			fsys.Remove(dst)
			if _, err := fsys.Stat(src); err == nil {
				if err := fsys.Rename(src, dst); err != nil {
					return err
				}
			}
		}
		db, err = Open(scriptOpts(w, 64*KB, true))
		if err != nil {
			return fmt.Errorf("R1: Open: %v", err)
		}
		defer db.Close()
		return expectKeys(db, want)
	})
}

// rotate-sync-deferred: unsynced puts, a batch that doesn't fit forces
// a roll and commits with Sync, a power loss at once (before the
// deferred fsync of the old segment).
func TestScriptedRotateSyncDeferred(t *testing.T) {
	fn := func(h *dsttest.Harness, m *dsttest.Machine) error {
		db, err := Open(scriptOpts(m.World(), 64*KB, false))
		if err != nil {
			return err
		}
		want := map[int][]byte{}
		for k := range 6 { // 48KB, unsynced
			want[k] = value(k, 8*KB)
			if err := db.Put(dstKey(k), want[k]); err != nil {
				return err
			}
		}
		b := db.NewBatch(BatchOptions{Sync: true})
		for k := 6; k < 9; k++ { // 24KB: doesn't fit, rolls
			want[k] = value(k, 8*KB)
			b.Put(dstKey(k), want[k])
		}
		if err := b.Commit(); err != nil {
			return err
		}
		// The roll synced the first segment, and the batch the second:
		// everything is durable.
		m.Crash()
		m.Restart()
		db, err = Open(scriptOpts(m.World(), 64*KB, false))
		if err != nil {
			return fmt.Errorf("R1: Open: %v", err)
		}
		defer db.Close()
		if err := expectKeys(db, want); err != nil {
			return fmt.Errorf("D/A after a crash: %v", err)
		}
		return nil
	}
	// What the power loss keeps of the unsynced puts is each seed's: the
	// script holds on every seed without the plant, and fails on some
	// with it.
	caught := 0
	for seed := uint64(1); seed <= 30; seed++ {
		if err := scriptSeed(t, seed, "", fn); err != nil {
			t.Fatalf("seed %d with no plant: %v", seed, err)
		}
		if err := scriptSeed(t, seed, "rotate-sync-deferred", fn); err != nil {
			if !strings.Contains(err.Error(), "D/A after a crash") {
				t.Fatalf("seed %d: %v", seed, err)
			}
			caught++
		}
	}
	if caught == 0 {
		t.Fatal("no seed of 30 lost the old segment's unsynced tail")
	}
	t.Logf("rotate-sync-deferred: %d of 30 seeds lose acknowledged writes", caught)
}

// merged-next-segment-skipped: a merge that finishes but isn't installed
// (Merge(false)), writes that roll the segment after it, then an Open,
// which installs it.
func TestScriptedNextSegment(t *testing.T) {
	checkScripted(t, "merged-next-segment-skipped", "C1: get", func(h *dsttest.Harness, m *dsttest.Machine) error {
		w := m.World()
		db, err := Open(scriptOpts(w, 64*KB, true))
		if err != nil {
			return err
		}
		want := map[int][]byte{}
		put := func(k, size int) error { want[k] = value(k, size); return db.Put(dstKey(k), want[k]) }
		for k := range 4 {
			if err := put(k, 1*KB); err != nil {
				return err
			}
		}
		if err := db.Merge(false); err != nil {
			return err
		}
		for k := 4; k < 22; k++ { // 144KB after the merge: past two segments
			if err := put(k, 8*KB); err != nil {
				return err
			}
		}
		if err := db.Close(); err != nil {
			return err
		}
		db, err = Open(scriptOpts(w, 64*KB, true))
		if err != nil {
			return fmt.Errorf("R1: Open: %v", err)
		}
		defer db.Close()
		return expectKeys(db, want)
	})
}

// torn-first-chunk-kept: a merge installed (Merge(true)), one write into
// the segment the merge rotated to, its chunk torn by a crash (here: its
// bytes damaged), then Open.
func TestScriptedTornFirstChunk(t *testing.T) {
	checkScripted(t, "torn-first-chunk-kept", "R1: Open", func(h *dsttest.Harness, m *dsttest.Machine) error {
		w := m.World()
		db, err := Open(scriptOpts(w, 64*KB, true))
		if err != nil {
			return err
		}
		for k := range 4 {
			if err := db.Put(dstKey(k), value(k, 1*KB)); err != nil {
				return err
			}
		}
		if err := db.Merge(true); err != nil {
			return err
		}
		if err := db.Put(dstKey(9), value(9, 1*KB)); err != nil {
			return err
		}
		active := db.dataFiles.ActiveSegmentID()
		if active < 2 {
			return fmt.Errorf("no rotation: active segment %d", active)
		}
		if err := db.Close(); err != nil {
			return err
		}
		f, err := w.FS().OpenFile(walSegment("db", active), 2, 0) // O_RDWR
		if err != nil {
			return err
		}
		f.WriteAt([]byte("torn torn torn"), 7) // inside the first chunk's data
		f.Close()
		db, err = Open(scriptOpts(w, 64*KB, true))
		if err != nil {
			return fmt.Errorf("R1: Open after a torn tail: %v", err)
		}
		return db.Close()
	})
}

// merge-hint-unsynced-multiseg: a merge whose output spans segments,
// then power loss before the hint file reached the disk.
func TestScriptedHintUnsynced(t *testing.T) {
	checkScripted(t, "merge-hint-unsynced-multiseg", "C1: get", func(h *dsttest.Harness, m *dsttest.Machine) error {
		db, err := Open(scriptOpts(m.World(), 64*KB, true))
		if err != nil {
			return err
		}
		want := map[int][]byte{}
		for k := range 20 { // 160KB live: the merge output fills three segments
			want[k] = value(k, 8*KB)
			if err := db.Put(dstKey(k), want[k]); err != nil {
				return err
			}
		}
		if err := db.Merge(false); err != nil {
			return err
		}
		m.Crash()
		m.Restart()
		db, err = Open(scriptOpts(m.World(), 64*KB, true))
		if err != nil {
			return fmt.Errorf("R1: Open: %v", err)
		}
		defer db.Close()
		return expectKeys(db, want)
	})
}

func walSegment(dir string, id uint32) string {
	return wal.SegmentFileName(dir, dataFileNameSuffix, id)
}

// The testbed's finding (no plant): a merge leaves out a record that a
// write during the merge superseded, and the install removes the
// original; if that write is unsynced, a power loss after the install
// loses both versions of the key. Here: k00 synced, a Merge(false) and
// an overwrite of k00 racing it, a clean reopen (which installs the
// merge), a power loss. k00 must read as one of its two values. Fails
// on some seeds without merge-syncs-newer-writes, on none with it.
func TestScriptedMergeSupersededUnsynced(t *testing.T) {
	fn := func(h *dsttest.Harness, m *dsttest.Machine) error {
		w := m.World()
		db, err := Open(scriptOpts(w, 64*KB, false))
		if err != nil {
			return err
		}
		old, newer := value(0, 1*KB), value(0, 2*KB)
		for k := range 8 {
			if err := db.Put(dstKey(k), value(k, 1*KB)); err != nil {
				return err
			}
		}
		if err := db.Sync(); err != nil {
			return err
		}
		var wg dst.WaitGroup
		var mergeErr error
		wg.Add(1)
		w.Go(func() { defer wg.Done(); mergeErr = db.Merge(false) })
		for range 3 { // a few chances to land between the rotation and the copy
			if err := db.Put(dstKey(0), newer); err != nil {
				return err
			}
			w.Yield()
		}
		wg.Wait()
		if mergeErr != nil {
			return mergeErr
		}
		if err := db.Close(); err != nil {
			return err
		}
		if db, err = Open(scriptOpts(w, 64*KB, false)); err != nil { // installs the merge
			return err
		}
		m.Crash()
		m.Restart()
		db, err = Open(scriptOpts(m.World(), 64*KB, false))
		if err != nil {
			return fmt.Errorf("R1: Open: %v", err)
		}
		defer db.Close()
		got, err := db.Get(dstKey(0))
		if err != nil || (string(got) != string(old) && string(got) != string(newer)) {
			return fmt.Errorf("D/A after a crash: k00 reads %d bytes, %v: neither its synced value nor the newer one", len(got), err)
		}
		return nil
	}
	without := strings.ReplaceAll(guidedFixes, ",merge-syncs-newer-writes", "")
	lost := 0
	for seed := uint64(1); seed <= 40; seed++ {
		if err := scriptFixes(t, seed, guidedFixes, "", fn); err != nil {
			t.Fatalf("seed %d with the fix: %v", seed, err)
		}
		if err := scriptFixes(t, seed, without, "", fn); err != nil {
			if !strings.Contains(err.Error(), "D/A after a crash") {
				t.Fatalf("seed %d without the fix: %v", seed, err)
			}
			lost++
		}
	}
	if lost == 0 {
		t.Fatal("no seed of 40 lost k00 without the fix")
	}
	t.Logf("without merge-syncs-newer-writes: %d of 40 seeds lose k00", lost)
}

// Finding 13 (no plant): Open creates the database directory but never
// syncs its parent, so on a disk whose directory changes survive a crash
// each on its own (simfs UnorderedDirs, as POSIX allows), a power loss
// can take the whole directory: every synced write. Here: Sync on, puts,
// a power loss, Open. Fails on some seeds without data-dir-synced, on
// none with it. Only seeds whose disk keeps directory changes unordered
// and doesn't lose power inside I/O calls are used.
func TestScriptedDataDirSynced(t *testing.T) {
	qualified := 0
	opts := dsttest.Options{Faults: fault.Enable(faults.Disk...), FaultPhase: time.Second, RecoveryPhase: time.Second}
	fn := func(h *dsttest.Harness, m *dsttest.Machine) error {
		if !h.On("disk.dirs-unordered") || h.Rate("disk.power-loss-in-io") > 0 {
			return nil
		}
		qualified++
		db, err := Open(scriptOpts(m.World(), 64*KB, true))
		if err != nil {
			return err
		}
		want := map[int][]byte{}
		for k := range 4 {
			want[k] = value(k, 1*KB)
			if err := db.Put(dstKey(k), want[k]); err != nil {
				return err
			}
		}
		m.Crash()
		m.Restart()
		db, err = Open(scriptOpts(m.World(), 64*KB, true))
		if err != nil {
			return fmt.Errorf("R1: Open: %v", err)
		}
		defer db.Close()
		if err := expectKeys(db, want); err != nil {
			return fmt.Errorf("D/A after a crash: %v", err)
		}
		return nil
	}
	without := strings.ReplaceAll(guidedFixes, ",data-dir-synced", "")
	lost := 0
	for seed := uint64(1); seed <= 200; seed++ {
		if err := scriptOn(t, seed, opts, guidedFixes, "", fn); err != nil {
			t.Fatalf("seed %d with the fix: %v", seed, err)
		}
		if err := scriptOn(t, seed, opts, without, "", fn); err != nil {
			if !strings.Contains(err.Error(), "D/A after a crash") {
				t.Fatalf("seed %d without the fix: %v", seed, err)
			}
			lost++
		}
	}
	t.Logf("%d runs on unordered disks", qualified)
	if lost == 0 {
		t.Fatal("no seed of 200 lost the database without the fix")
	}
	t.Logf("without data-dir-synced: %d of 200 seeds lose every synced put", lost)
}

// crashAfterRename is an FS that crashes its machine just after renaming
// a file whose new name ends in suffix; later calls fail.
type crashAfterRename struct {
	dst.FS
	suffix  string
	crash   func()
	crashed bool
}

func (c *crashAfterRename) Rename(oldpath, newpath string) error {
	if c.crashed {
		return errors.New("crashed")
	}
	err := c.FS.Rename(oldpath, newpath)
	if strings.HasSuffix(newpath, c.suffix) {
		c.crashed = true
		c.crash()
	}
	return err
}

func (c *crashAfterRename) Remove(name string) error {
	if c.crashed {
		return errors.New("crashed")
	}
	return c.FS.Remove(name)
}

func (c *crashAfterRename) RemoveAll(name string) error {
	if c.crashed {
		return errors.New("crashed")
	}
	return c.FS.RemoveAll(name)
}

// Finding 14 (no plant): installing a merge renames the merged segments,
// the hint file, then MERGEFIN into the data directory, and syncs it only
// at the end. A crash may keep a later directory change and drop an
// earlier one (simfs UnorderedDirs), so a power loss there can leave
// MERGEFIN, which tells Open the segments it names are merged, without
// the merged segments and hint file: their keys are lost. Here: a
// finished Merge(false), its install cut by a power loss just after
// MERGEFIN's rename, then Open. Fails on some seeds without
// merge-install-ordered, on none with it.
func TestScriptedMergeInstallOrdered(t *testing.T) {
	opts := dsttest.Options{Faults: fault.Enable(faults.Disk...), FaultPhase: time.Second, RecoveryPhase: time.Second}
	fn := func(h *dsttest.Harness, m *dsttest.Machine) error {
		if !h.On("disk.dirs-unordered") || h.Rate("disk.power-loss-in-io") > 0 {
			return nil
		}
		w := m.World()
		db, err := Open(scriptOpts(w, 64*KB, true))
		if err != nil {
			return err
		}
		want := map[int][]byte{}
		for k := range 12 {
			want[k] = value(k, 8*KB)
			if err := db.Put(dstKey(k), want[k]); err != nil {
				return err
			}
		}
		if err := db.Merge(false); err != nil {
			return err
		}
		if err := db.Close(); err != nil {
			return err
		}
		fsys := &crashAfterRename{FS: w.FS(), suffix: mergeFinNameSuffix, crash: m.Crash}
		loadMergeFiles(fsys, "db", func(string) {}) // cut short by the crash
		if !fsys.crashed {
			return errors.New("the install never renamed MERGEFIN")
		}
		m.Restart()
		db, err = Open(scriptOpts(m.World(), 64*KB, true))
		if err != nil {
			return fmt.Errorf("R1: Open: %v", err)
		}
		defer db.Close()
		if err := expectKeys(db, want); err != nil {
			return fmt.Errorf("D/A after a crash: %v", err)
		}
		return nil
	}
	without := strings.ReplaceAll(guidedFixes, ",merge-install-ordered", "")
	lost := 0
	for seed := uint64(1); seed <= 200; seed++ {
		if err := scriptOn(t, seed, opts, guidedFixes, "", fn); err != nil {
			t.Fatalf("seed %d with the fix: %v", seed, err)
		}
		if err := scriptOn(t, seed, opts, without, "", fn); err != nil {
			if !strings.Contains(err.Error(), "D/A after a crash") && !strings.Contains(err.Error(), "C1") {
				t.Fatalf("seed %d without the fix: %v", seed, err)
			}
			lost++
		}
	}
	if lost == 0 {
		t.Fatal("no seed of 200 lost keys without the fix")
	}
	t.Logf("without merge-install-ordered: %d of 200 seeds lose merged keys", lost)
}
