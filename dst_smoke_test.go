package rosedb

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/rosedblabs/wal"
)

// The smoke sweep: rosedb on one simulated machine, no faults. One writer
// (puts, deletes, batches), two readers, merges and clean reopens; at the
// end every key reads what the writer last wrote. It shows the migration
// runs under the simulator (no escapes, no deadlocks, deterministic), not
// the contract (dst_test.go, phase 1 item 2).

const smokeKeys = 8

func smokeKey(i int) []byte { return []byte(fmt.Sprintf("k%02d", i)) }

// smokeValue is a value for key i at writer step n, of a size drawn from
// the step, sometimes spanning wal's 32KB blocks.
func smokeValue(i, n int) []byte {
	size := (n * 7919) % 200
	if n%9 == 0 {
		size = 30000 + (n*131)%40000
	}
	v := bytes.Repeat([]byte{byte('a' + n%26)}, size)
	return append([]byte(fmt.Sprintf("%d:%d:", i, n)), v...)
}

func smoke(h *dsttest.Harness) {
	model := map[string][]byte{} // what the writer last wrote; nil: deleted
	var finalErr error
	finished := false
	h.Machine("db", func(w *dst.World) {
		opts := DefaultOptions
		opts.World, opts.DirPath, opts.SegmentSize = w, "db", 256*KB
		db, err := Open(opts)
		if err != nil {
			h.Fail(fmt.Errorf("open: %v", err))
			return
		}
		var cur = db // the open DB; readers and merges use whichever is current
		var wg dst.WaitGroup
		stop := false
		r := w.Rand()
		reader := func() {
			defer wg.Done()
			for !stop {
				i := w.Rand().IntN(smokeKeys)
				if _, err := cur.Get(smokeKey(i)); err != nil && !errors.Is(err, ErrKeyNotFound) && !errors.Is(err, ErrDBClosed) {
					h.Fail(fmt.Errorf("get: %v", err))
				}
				w.Sleep(time.Duration(w.Rand().IntN(3)) * time.Millisecond)
			}
		}
		wg.Add(2)
		w.Go(reader)
		w.Go(reader)
		for n := 1; h.Phase() == dsttest.Faulty; n++ {
			i := r.IntN(smokeKeys)
			switch x := r.IntN(100); {
			case x < 55:
				v := smokeValue(i, n)
				if err := cur.Put(smokeKey(i), v); err != nil {
					h.Fail(fmt.Errorf("put: %v", err))
					return
				}
				model[string(smokeKey(i))] = v
			case x < 70:
				if err := cur.Delete(smokeKey(i)); err != nil {
					h.Fail(fmt.Errorf("delete: %v", err))
					return
				}
				model[string(smokeKey(i))] = nil
			case x < 85:
				b := cur.NewBatch(BatchOptions{Sync: r.IntN(2) == 0})
				writes := map[string][]byte{}
				for range 1 + r.IntN(4) {
					j := r.IntN(smokeKeys)
					if r.IntN(4) == 0 {
						b.Delete(smokeKey(j))
						writes[string(smokeKey(j))] = nil
					} else {
						v := smokeValue(j, n)
						b.Put(smokeKey(j), v)
						writes[string(smokeKey(j))] = v
					}
				}
				if r.IntN(5) == 0 {
					b.Rollback()
					h.Sometimes("batch rolled back")
					break
				}
				if err := b.Commit(); errors.Is(err, wal.ErrPendingSizeTooLarge) {
					h.Sometimes("batch larger than a segment refused")
					break // refused before writing: nothing applied
				} else if err != nil {
					h.Fail(fmt.Errorf("commit: %v", err))
					return
				}
				for k, v := range writes {
					model[k] = v
				}
			case x < 88:
				if err := cur.Merge(r.IntN(2) == 0); err != nil && !errors.Is(err, ErrMergeRunning) {
					h.Fail(fmt.Errorf("merge: %v", err))
					return
				}
				h.Sometimes("merged")
			case x < 90:
				stop = true
				wg.Wait()
				if err := cur.Close(); err != nil {
					h.Fail(fmt.Errorf("close: %v", err))
					return
				}
				if cur, err = Open(opts); err != nil {
					h.Fail(fmt.Errorf("reopen: %v", err))
					return
				}
				h.Sometimes("reopened")
				stop = false
				wg.Add(2)
				w.Go(reader)
				w.Go(reader)
			}
			if r.IntN(3) == 0 {
				w.Sleep(time.Duration(r.IntN(5)) * time.Millisecond)
			}
		}
		stop = true
		wg.Wait()
		for i := range smokeKeys {
			k := smokeKey(i)
			got, err := cur.Get(k)
			want := model[string(k)]
			switch {
			case want == nil && !errors.Is(err, ErrKeyNotFound):
				finalErr = fmt.Errorf("%s: deleted or never written, got %d bytes, err %v", k, len(got), err)
			case want != nil && (err != nil || !bytes.Equal(got, want)):
				finalErr = fmt.Errorf("%s: want %d bytes, got %d bytes, err %v", k, len(want), len(got), err)
			}
			if finalErr != nil {
				break
			}
		}
		if err := cur.Close(); err != nil && finalErr == nil {
			finalErr = fmt.Errorf("final close: %v", err)
		}
		finished = true
	})
	h.Final("every key reads what was last written", func(*dst.World) error {
		if !finished {
			return errors.New("the workload never finished")
		}
		return finalErr
	})
	h.Expect("merged", "reopened", "batch rolled back")
}

// TestDSTSmoke: scheduling only, no faults.
func TestDSTSmoke(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 200, FaultPhase: 3 * time.Second, RecoveryPhase: 2 * time.Second, DeterminismChecks: 20}, smoke)
}
