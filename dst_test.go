package rosedb

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"
	"github.com/rosedblabs/wal"
)

// rosedb's contract, as these tests check it (DST.md section 1):
//
//   - D1: with Sync, or a batch committed with Sync, a write that returned
//     survives any crash.
//   - D2: without Sync, power loss loses a prefix of the recent writes:
//     never a later write without an earlier one.
//   - D3: DB.Sync makes every write before it durable.
//   - D4: once one instance has written BytesPerSync bytes since its last
//     sync (or its Open), the writes so far are durable (counted here as
//     key and value bytes, fewer than the WAL writes, so the check is
//     conservative).
//   - A1: a batch is all or nothing, through any crash.
//   - R1: Open succeeds after any crash; R2: the store then keeps working.
//   - C1, C3: single-key reads are linearizable and byte-exact, deleted
//     keys read as not found, and no key that was never written appears.
//   - C2: scans are ordered, unique, and yield each key with a value it
//     held while the scan ran (batches promise no isolation, so a scan may
//     see part of one).
//   - M1, M2: merges change no read, and crashes in or after one lose
//     nothing durable.
//
// The writer is single, so the order of writes is the commit order and
// the model knows the state after each one. Everything below the model is
// on one simulated machine and dies with it.

// cfg is a seed's configuration, drawn from the seed.
type cfg struct {
	sync         bool  // Options.Sync
	bytesPerSync int   // Options.BytesPerSync (0: none)
	segmentSize  int64 // Options.SegmentSize
	keys         int
	largeShare   float64 // share of values larger than a WAL block (32KB)
	readers      int
	batchSync    float64 // share of batches committed with Sync
	dbSyncShare  float64 // share of writer steps that call DB.Sync
}

func drawCfg(seed uint64) cfg {
	r := rand.New(rand.NewPCG(seed, 0x0005eedb))
	c := cfg{
		sync:        r.IntN(3) == 0,
		segmentSize: int64(128+r.IntN(896)) * KB,
		keys:        4 + r.IntN(21),
		largeShare:  []float64{0, 0.02, 0.1}[r.IntN(3)],
		readers:     r.IntN(4),
		batchSync:   []float64{0, 0.2, 0.8}[r.IntN(3)],
		dbSyncShare: []float64{0, 0.02, 0.1}[r.IntN(3)],
	}
	if r.IntN(3) == 0 {
		c.bytesPerSync = (1 + r.IntN(64)) * KB
	}
	return c
}

func (c cfg) String() string {
	return fmt.Sprintf("sync=%v bytesPerSync=%d segment=%dKB keys=%d large=%.2f readers=%d batchSync=%.1f dbSync=%.2f",
		c.sync, c.bytesPerSync, c.segmentSize/KB, c.keys, c.largeShare, c.readers, c.batchSync, c.dbSyncShare)
}

// ---- values ----

// A value names its key and write: "kKK/ID/" then filler derived from the
// ID, so a read identifies the write it came from and is checked byte for
// byte. ID 0 is "absent".

type valInfo struct {
	key  int
	size int
}

func dstKey(i int) []byte { return []byte(fmt.Sprintf("k%02d", i)) }

func valueBytes(key int, id uint32, size int) []byte {
	b := []byte(fmt.Sprintf("k%02d/%d/", key, id))
	for i := len(b); i < size; i++ {
		b = append(b, byte(id*31+uint32(i)*7))
	}
	return b
}

// ---- the model ----

type kv struct {
	key int
	id  uint32 // 0: delete
}

type modelOp struct {
	name      string
	writes    []kv
	invokedAt int64
	ackedAt   int64 // 0: not acknowledged (in flight, or interrupted)
	bytes     int   // key and value bytes, for BytesPerSync
}

// model is what the test knows, outside the machine. states[s] is the
// state after the first s ops (states[0] is empty); durable is the
// smallest s a crash may leave.
type model struct {
	cfg      cfg
	vals     map[uint32]valInfo
	nextID   uint32
	ops      []modelOp
	states   [][]uint32
	durable  int
	tick     int64 // a logical clock: one goroutine runs at a time
	unsynced int   // bytes acknowledged since the last durable point
	openedAt int   // the first op of the current instance (its BytesPerSync count starts there)
}

func newModel(c cfg) *model {
	return &model{cfg: c, vals: map[uint32]valInfo{}, nextID: 1, states: [][]uint32{make([]uint32, c.keys)}}
}

func (m *model) now() int64 { m.tick++; return m.tick }

func (m *model) newValue(key, size int) uint32 {
	id := m.nextID
	m.nextID++
	m.vals[id] = valInfo{key, size}
	return id
}

func (m *model) value(id uint32) []byte {
	v := m.vals[id]
	return valueBytes(v.key, id, v.size)
}

// invoke records a write about to be made; it returns its index.
func (m *model) invoke(name string, writes []kv) int {
	next := slices.Clone(m.states[len(m.states)-1])
	final := map[int]uint32{} // a batch writes one record per key: its last
	for _, w := range writes {
		next[w.key] = w.id
		final[w.key] = w.id
	}
	n := 0 // bytes for BytesPerSync: key and value of each record written
	for k, id := range final {
		n += len(dstKey(k))
		if id != 0 {
			n += m.vals[id].size
		}
	}
	m.ops = append(m.ops, modelOp{name: name, writes: writes, invokedAt: m.now(), bytes: n})
	m.states = append(m.states, next)
	return len(m.ops) - 1
}

// refused drops the last op: it definitely didn't happen.
func (m *model) refused(i int) {
	m.ops, m.states = m.ops[:i], m.states[:i+1]
}

// acked records op i's success; synced says it was durable on return.
//
// BytesPerSync (D4): rosedb counts its WAL chunks' bytes (at least the
// model's key and value bytes) from its own last sync, which the model
// doesn't see. If the model's bytes over ops a..i reach BytesPerSync,
// rosedb synced at some op in a..i (else its count at i would have
// reached it, and it would have synced at i): op a is durable, but op i
// need not be.
func (m *model) acked(i int, synced bool) {
	m.ops[i].ackedAt = m.now()
	m.unsynced += m.ops[i].bytes
	if synced {
		m.markDurable(i + 1)
		return
	}
	if m.cfg.bytesPerSync > 0 {
		sum := 0
		for a := i; a >= m.openedAt; a-- {
			if sum += m.ops[a].bytes; sum >= m.cfg.bytesPerSync {
				m.markDurable(a + 1)
				break
			}
		}
	}
}

// opened records a new instance: its BytesPerSync count starts at Open
// (a Close doesn't sync, and an instance can't know what an earlier one
// left unsynced), so the count restarts; what is durable doesn't change.
func (m *model) opened() { m.unsynced, m.openedAt = 0, len(m.ops) }

// rolled records that the last op's write rolled the log to a new segment:
// the WAL syncs the old segment first, so every earlier op is durable, and
// a BytesPerSync count restarts from the last op. (Without this the model
// would expect a BytesPerSync sync sooner than a WAL that counts from its
// last sync owes one.)
func (m *model) rolled() {
	last := len(m.ops) - 1
	if last < 0 || m.durable > last {
		return
	}
	m.markDurable(last)
	m.unsynced = m.ops[last].bytes
}

func (m *model) markDurable(s int) {
	if s > m.durable {
		m.durable = s
	}
	m.unsynced = 0
}

// readWindow is the states a read that started at tick from and ended
// now may have seen: from the last op acknowledged before it started to
// the last op invoked before it ended.
func (m *model) readWindow(from int64) (lo, hi int) {
	for i, o := range m.ops {
		if o.ackedAt != 0 && o.ackedAt < from {
			lo = i + 1
		}
		hi = i + 1
	}
	return lo, hi
}

func (m *model) describe(s int) string {
	var parts []string
	for k, id := range m.states[s] {
		if id != 0 {
			parts = append(parts, fmt.Sprintf("k%02d=%d", k, id))
		}
	}
	return "{" + strings.Join(parts, " ") + "}"
}

// recover finds which prefix a recovered state is: the largest s in
// [floor, len(ops)] whose state matches. A crash keeps no op that wasn't
// invoked; a power loss keeps every op up to durable (floor = durable), a
// kill every acknowledged one (floor = acknowledged()).
func (m *model) recover(got []uint32, floor int) (int, error) {
	for s := len(m.states) - 1; s >= floor; s-- {
		if slices.Equal(m.states[s], got) {
			return s, nil
		}
	}
	// Explain: the closest state, and which keys differ.
	best, bestDiff := -1, 1<<30
	for s := range m.states {
		d := 0
		for k := range got {
			if got[k] != m.states[s][k] {
				d++
			}
		}
		if d < bestDiff || (d == bestDiff && s > best) {
			best, bestDiff = s, d
		}
	}
	var diffs []string
	for k := range got {
		if got[k] != m.states[best][k] {
			diffs = append(diffs, fmt.Sprintf("k%02d: got %d, state %d has %d", k, got[k], best, m.states[best][k]))
		}
	}
	what := fmt.Sprintf("closest is state %d of %d (after %q)", best, len(m.states)-1, opName(m, best))
	if best < floor {
		what += fmt.Sprintf(", before state %d (after %q), the least that must survive", floor, opName(m, floor))
	}
	return 0, fmt.Errorf("the recovered state is no prefix of the writes from state %d on: %s; %s", floor, what, strings.Join(diffs, "; "))
}

func opName(m *model, s int) string {
	if s == 0 {
		return "nothing"
	}
	return m.ops[s-1].name
}

// acknowledged is the number of ops up to the last acknowledged one.
func (m *model) acknowledged() int {
	n := 0
	for i, o := range m.ops {
		if o.ackedAt != 0 {
			n = i + 1
		}
	}
	return n
}

// truncate keeps the first s ops, as a crash did. After a power loss what
// was recovered is on the platter, so durable now; after a kill it may
// still be only in the page cache, so durability stays as it was.
func (m *model) truncate(s int, kill bool) {
	m.ops, m.states = m.ops[:s], m.states[:s+1]
	if !kill {
		m.durable, m.unsynced = s, 0
	}
	m.durable = min(m.durable, s)
}

// ---- reading the database ----

// decode identifies the write a value read for key came from.
func (m *model) decode(key int, v []byte) (uint32, error) {
	parts := strings.SplitN(string(v[:min(len(v), 32)]), "/", 3)
	if len(parts) < 3 {
		return 0, fmt.Errorf("k%02d: garbage value (%d bytes): %q", key, len(v), v[:min(len(v), 32)])
	}
	id64, err := strconv.ParseUint(parts[1], 10, 32)
	id := uint32(id64)
	info, ok := m.vals[id]
	if err != nil || !ok || parts[0] != fmt.Sprintf("k%02d", key) || info.key != key {
		return 0, fmt.Errorf("k%02d: a value never written to it (%d bytes): %q", key, len(v), v[:min(len(v), 32)])
	}
	if !bytes.Equal(v, m.value(id)) {
		return 0, fmt.Errorf("k%02d: write %d's value is corrupt (%d bytes, want %d)", key, id, len(v), info.size)
	}
	return id, nil
}

// readAll reads every key and scans for keys that were never written.
func readAll(db *DB, m *model) ([]uint32, error) {
	got := make([]uint32, m.cfg.keys)
	for k := range m.cfg.keys {
		v, err := db.Get(dstKey(k))
		switch {
		case errors.Is(err, ErrKeyNotFound):
		case err != nil:
			return nil, fmt.Errorf("get k%02d: %v", k, err)
		default:
			if got[k], err = m.decode(k, v); err != nil {
				return nil, err
			}
		}
	}
	var scanErr error
	db.AscendKeys(nil, false, func(key []byte) (bool, error) {
		if k, ok := keyIndex(key, m.cfg.keys); !ok {
			scanErr = fmt.Errorf("a key that was never written: %q", key)
			return false, nil
		} else if got[k] == 0 {
			// The index has it but Get says not found: only an expired
			// key may (no TTLs here).
			scanErr = fmt.Errorf("k%02d is in the index but reads as not found", k)
			return false, nil
		}
		return true, nil
	})
	return got, scanErr
}

func keyIndex(key []byte, n int) (int, bool) {
	if len(key) != 3 || key[0] != 'k' {
		return 0, false
	}
	k, err := strconv.Atoi(string(key[1:]))
	return k, err == nil && k >= 0 && k < n
}

// ---- the harness ----

// features (h.Feature), each on in half the seeds.
const (
	featMerge      = "merge"              // a background merger, with and without reopen
	featReopen     = "clean reopen"       // the writer closes and reopens the database
	featCloseRace  = "close during merge" // Close doesn't wait for the merger (as AutoMerge's cron)
	featIterators  = "iterators"          // readers scan with iterators
	featLargeBatch = "large batches"      // batches of up to 8 writes
)

// scenario varies the contract test.
type scenario struct {
	// guided: record rosedb's own situations as markers (Options.mark),
	// and register the abstract state and progress quantities guided
	// exploration steers by (probe).
	guided bool

	// finalPowerLoss: after the quiet run, cut the power and check that
	// everything synced survived. Known bugs (findings 1 and 2) break it,
	// so the default build's sweep leaves it out (the dstbugs build runs it
	// with the candidate fixes on).
	finalPowerLoss bool
}

// contract runs the workload and checks the contract.
func contract(h *dsttest.Harness, sc scenario, expect ...string) {
	c := drawCfg(h.Seed())
	m := newModel(c)
	merge, reopen, closeRace, iterators, largeBatch := h.Feature(featMerge), h.Feature(featReopen), h.Feature(featCloseRace), h.Feature(featIterators), h.Feature(featLargeBatch)
	h.Logf("rosedb config: %v", c)
	boots, bootChecks := 0, 0
	quietDone := false // the quiet run after the fault phase finished
	var quietErr error
	var mach *dsttest.Machine
	var pr *probe
	if sc.guided {
		pr = newProbe(h, m)
	}
	mach = h.Machine("db", func(w *dst.World) {
		boots++
		opts := DefaultOptions
		opts.World, opts.DirPath = w, "db"
		if pr != nil {
			opts.mark = pr.mark
			pr.booted()
		}
		opts.Sync, opts.BytesPerSync, opts.SegmentSize = c.sync, uint32(c.bytesPerSync), c.segmentSize
		if boots > 1 { // at the first boot it would move the whole run
			logDir(w, "db")
			logDir(w, "db-merge")
		}
		if _, err := w.FS().Stat("db-merge"); err == nil {
			h.Sometimes("merge output present at Open")
		}
		db, err := openRetrying(w, opts)
		if err != nil {
			h.Failf("R1: Open failed after %s: %v", map[bool]string{true: "a crash", false: "boot"}[boots > 1], err)
			return
		}
		got, err := readAllRetrying(w, db, m)
		if err != nil {
			h.Failf("after Open: %v", err)
			return
		}
		kill := boots > 1 && mach != nil && mach.Killed()
		floor, what := m.durable, "a crash"
		if kill {
			floor, what = m.acknowledged(), "a kill"
			h.Sometimes("restarted after a kill")
		}
		s, err := m.recover(got, floor)
		if err != nil {
			h.Failf("D/A after %s: %v (%d ops, durable %d, acknowledged %d)", what, err, len(m.ops), m.durable, m.acknowledged())
			return
		}
		if boots > 1 {
			h.Sometimes("restarted after a crash")
			if s < len(m.ops) && m.ops[len(m.ops)-1].ackedAt == 0 && s == len(m.ops)-1 {
				h.Sometimes("an interrupted write was lost")
			}
			if len(m.ops) > 0 && m.ops[len(m.ops)-1].ackedAt == 0 && s == len(m.ops) {
				h.Sometimes("an interrupted write survived")
			}
			for i := s; i < len(m.ops); i++ {
				if m.ops[i].ackedAt != 0 {
					h.Sometimes("power loss lost acknowledged writes")
					break
				}
			}
		}
		w.Logf("model: recovered state %d of %d (durable %d): %s", s, len(m.ops), m.durable, m.describe(s))
		m.truncate(s, kill)
		m.opened()
		bootChecks++
		if quietDone {
			return // the final power loss: checked; nothing more to do
		}
		run(h, w, m, db, opts, c, &runFeatures{merge, reopen, closeRace, iterators, largeBatch, pr}, func(err error) {
			quietErr = err
			quietDone = true
		})
	})
	h.Final("the quiet run finished, and a power loss after it kept everything synced", func(w *dst.World) error {
		if !quietDone {
			return errors.New("the quiet run after the fault phase never finished")
		}
		if quietErr != nil {
			return quietErr
		}
		if !sc.finalPowerLoss {
			return nil
		}
		before := bootChecks
		mach.Crash()
		mach.Restart()
		for range 500 {
			if bootChecks > before {
				return nil
			}
			w.Sleep(10 * time.Millisecond)
		}
		return errors.New("after the final power loss the database never finished recovering")
	})
	h.Expect(append([]string{"batch rolled back", "DB.Sync"}, expect...)...)
}

type runFeatures struct {
	merge, reopen, closeRace, iterators, largeBatch bool
	probe                                           *probe // nil but in guided runs
}

// run is one incarnation: the writer, readers and merger, until the fault
// phase ends; then the quiet run's checks.
func run(h *dsttest.Harness, w *dst.World, m *model, db *DB, opts Options, c cfg, f *runFeatures, done func(error)) {
	r := w.Rand()
	cur := db
	// life: readers and the merger hold it shared per call; the writer
	// takes it to close and reopen (except that with closeRace the merger
	// doesn't hold it, as AutoMerge's cron job doesn't).
	var life dst.RWMutex
	stop := false
	var wg dst.WaitGroup
	fail := func(format string, args ...any) { h.Failf(format, args...); stop = true }

	reader := func(rid int) {
		defer wg.Done()
		for !stop {
			life.RLock()
			d := cur
			switch {
			case f.iterators && r.IntN(4) == 0:
				checkScan(h, w, m, d, r.IntN(2) == 0, fail)
			default:
				k := r.IntN(c.keys)
				from := m.now()
				v, err := d.Get(dstKey(k))
				var id uint32
				switch {
				case errors.Is(err, ErrKeyNotFound):
				case diskErr(err):
					h.Sometimes("read failed with a disk error")
					err = errDiskSkip // no value to check
				case err != nil:
					fail("C1: get k%02d: %v", k, err)
				default:
					var derr error
					if id, derr = m.decode(k, v); derr != nil {
						fail("C1/C3: %v", derr)
					}
				}
				if err == nil || errors.Is(err, ErrKeyNotFound) {
					lo, hi := m.readWindow(from)
					ok := false
					for s := lo; s <= hi; s++ {
						ok = ok || m.states[s][k] == id
					}
					if !ok {
						fail("C1: reader %d read k%02d = %d, but it held %v while the read ran (states %d to %d)", rid, k, id, valuesIn(m, k, lo, hi), lo, hi)
					}
				}
			}
			life.RUnlock()
			if r.IntN(2) == 0 {
				w.Sleep(time.Duration(r.IntN(3000)) * time.Microsecond)
			}
		}
	}
	merger := func() {
		defer wg.Done()
		for !stop {
			w.Sleep(time.Duration(20+r.IntN(200)) * time.Millisecond)
			if stop {
				return
			}
			if !f.closeRace {
				life.RLock()
			}
			d := cur
			reopen := r.IntN(2) == 0
			w.Logf("merge(%v): start, after op %d", reopen, len(m.ops))
			err := d.Merge(reopen)
			w.Logf("merge(%v): end: %v", reopen, err)
			switch {
			case err == nil:
				h.Sometimes(fmt.Sprintf("merge completed (reopen %v)", reopen))
			case errors.Is(err, ErrMergeRunning):
			case errors.Is(err, ErrDBClosed) && f.closeRace:
				h.Sometimes("merge found the database closed")
			case diskErr(err):
				h.Sometimes("merge failed with a disk error")
			default:
				fail("merge(%v): %v", reopen, err)
			}
			if !f.closeRace {
				life.RUnlock()
			}
		}
	}
	for i := range c.readers {
		wg.Add(1)
		w.Go(func() { reader(i) })
	}
	if f.merge {
		wg.Add(1)
		w.Go(merger)
	}

	maxBatch := 4
	if f.largeBatch {
		maxBatch = 8
	}
	valueSize := func() int {
		switch x := r.Float64(); {
		case x < c.largeShare:
			return 32*KB + r.IntN(70*KB)
		case x < c.largeShare+0.05: // near a block boundary
			return 32*KB - 40 + r.IntN(80)
		case x < c.largeShare+0.2:
			return 1*KB + r.IntN(7*KB)
		default:
			return r.IntN(200)
		}
	}
	stopWriting := false // after a synced commit failed: see write
	write := func(name string, writes []kv, do func() error, synced bool) bool {
		i := m.invoke(name, writes)
		w.Logf("model: invoke op %d: %s", i, name)
		err := do()
		switch {
		case err == nil:
			m.acked(i, synced || c.sync)
			w.Logf("model: acked op %d (durable %d)", i, m.durable)
			if len(writes) > 0 && m.vals[writes[0].id].size > 32*KB {
				h.Sometimes("value spanning blocks")
			}
			return true
		case errors.Is(err, wal.ErrPendingSizeTooLarge), errors.Is(err, wal.ErrValueTooLarge):
			m.refused(i) // refused before writing
			h.Sometimes("write larger than a segment refused")
			return true
		case diskErr(err) && pathOp(err) != "sync":
			// The append failed: a correct log keeps no trace of it, so
			// later writes must not depend on it (if a partial record
			// stays and the log appends after it, recovery cuts off the
			// later, acknowledged writes, and D/A says so).
			m.refused(i)
			h.Sometimes("write failed with a disk error")
			return true
		case diskErr(err):
			// The fsync of a synced commit failed: whether the write
			// survives is unknown, so it stays the last op of this
			// incarnation (the prefix check allows either).
			h.Sometimes("synced commit failed with a disk error")
			stopWriting = true
			return true
		default:
			fail("%s: %v", name, err)
			return false
		}
	}

	for n := 0; h.Phase() == dsttest.Faulty && !stop; n++ {
		if stopWriting {
			w.Sleep(10 * time.Millisecond) // until the next crash, or the fault phase's end
			continue
		}
		k := r.IntN(c.keys)
		seg := cur.dataFiles.ActiveSegmentID()
		switch x := r.Float64(); {
		case x < c.dbSyncShare:
			at := len(m.ops)
			if err := cur.Sync(); err != nil {
				if diskErr(err) {
					// Nothing is promised; writing goes on, as an
					// application's would, and a later Sync must make
					// everything durable again.
					h.Sometimes("DB.Sync failed with a disk error")
					break
				}
				fail("DB.Sync: %v", err)
				break
			}
			m.markDurable(at)
			h.Sometimes("DB.Sync")
		case x < 0.45:
			id := m.newValue(k, valueSize())
			write(fmt.Sprintf("put k%02d=%d", k, id), []kv{{k, id}}, func() error { return cur.Put(dstKey(k), m.value(id)) }, false)
		case x < 0.6:
			write(fmt.Sprintf("delete k%02d", k), []kv{{k, 0}}, func() error { return cur.Delete(dstKey(k)) }, false)
		case x < 0.95:
			synced := r.Float64() < c.batchSync
			b := cur.NewBatch(BatchOptions{Sync: synced})
			var writes []kv
			var names []string
			for range 1 + r.IntN(maxBatch) {
				j := r.IntN(c.keys)
				var err error
				if r.IntN(4) == 0 {
					writes = append(writes, kv{j, 0})
					names = append(names, fmt.Sprintf("del k%02d", j))
					err = b.Delete(dstKey(j))
				} else {
					id := m.newValue(j, valueSize())
					writes = append(writes, kv{j, id})
					names = append(names, fmt.Sprintf("k%02d=%d", j, id))
					err = b.Put(dstKey(j), m.value(id))
				}
				if err != nil {
					fail("batch write: %v", err)
				}
			}
			if r.IntN(8) == 0 {
				if err := b.Rollback(); err != nil {
					fail("rollback: %v", err)
				}
				h.Sometimes("batch rolled back")
				break
			}
			write(fmt.Sprintf("batch(sync %v)[%s]", synced, strings.Join(names, " ")), writes, b.Commit, synced)
		default:
			if !f.reopen && !f.closeRace {
				break
			}
			life.Lock()
			// E1: a second instance can't open the directory while it's open.
			if d2, err := Open(opts); !errors.Is(err, ErrDatabaseIsUsing) {
				fail("E1: a second Open while the database is open: %v, want ErrDatabaseIsUsing", err)
				if err == nil {
					d2.Close()
				}
				life.Unlock()
				break
			}
			h.Sometimes("second open refused")
			w.Logf("writer: close, after op %d", len(m.ops))
			if err := cur.Close(); err != nil && !diskErr(err) {
				fail("close: %v", err)
				life.Unlock()
				break
			}
			d, err := openRetrying(w, opts)
			if err != nil {
				fail("R2: reopen after a clean close: %v", err)
				life.Unlock()
				break
			}
			cur = d
			m.opened()
			w.Logf("writer: reopened")
			if got, err := readAllRetrying(w, cur, m); err != nil {
				fail("after a clean reopen: %v", err)
			} else if want := m.states[len(m.states)-1]; !slices.Equal(got, want) {
				fail("R2: a clean close and reopen changed what reads return: read %v, want %v", got, want)
			}
			h.Sometimes("clean reopen")
			life.Unlock()
		}
		if now := cur.dataFiles.ActiveSegmentID(); now != seg {
			h.Sometimes("segment rolled")
			m.rolled()
			seg = now
		}
		if f.probe != nil {
			f.probe.wrote(uint32(seg))
		}
		if r.IntN(3) == 0 {
			w.Sleep(time.Duration(r.IntN(5000)) * time.Microsecond)
		}
	}
	stop = true
	wg.Wait()
	if h.Phase() == dsttest.Faulty {
		return // a check failed
	}
	// The quiet run: no more faults. Everything must read as written,
	// through a merge with reopen, a clean reopen, and (in Final) a power
	// loss after a Sync.
	check := func(when string) error {
		got, err := readAll(cur, m)
		if err != nil {
			return fmt.Errorf("quiet run, %s: %v", when, err)
		}
		if want := m.states[len(m.states)-1]; !slices.Equal(got, want) {
			return fmt.Errorf("quiet run, %s: read %v, want %v", when, got, want)
		}
		return nil
	}
	if err := check("before merging"); err != nil {
		done(err)
		return
	}
	logDir(w, "db")
	if err := cur.Merge(true); err != nil {
		done(fmt.Errorf("quiet run: merge: %v", err))
		return
	}
	logDir(w, "db")
	if err := check("after Merge(true)"); err != nil {
		done(err)
		return
	}
	if err := cur.Close(); err != nil {
		done(fmt.Errorf("quiet run: close: %v", err))
		return
	}
	d, err := Open(opts)
	if err != nil {
		done(fmt.Errorf("quiet run: reopen: %v", err))
		return
	}
	cur = d
	if err := check("after a clean reopen"); err != nil {
		done(err)
		return
	}
	// A few more writes, so that the final power loss after DB.Sync has
	// something only DB.Sync can have made durable (the merge synced the
	// rest).
	for k := range min(3, c.keys) {
		id := m.newValue(k, 64)
		i := m.invoke(fmt.Sprintf("quiet put k%02d=%d", k, id), []kv{{k, id}})
		if err := cur.Put(dstKey(k), m.value(id)); err != nil {
			done(fmt.Errorf("quiet run: put: %v", err))
			return
		}
		m.acked(i, c.sync)
	}
	at := len(m.ops)
	if err := cur.Sync(); err != nil {
		done(fmt.Errorf("quiet run: sync: %v", err))
		return
	}
	m.markDurable(at)
	logDir(w, "db")
	done(nil)
}

func valuesIn(m *model, k, lo, hi int) []uint32 {
	var out []uint32
	for s := lo; s <= hi; s++ {
		if v := m.states[s][k]; len(out) == 0 || out[len(out)-1] != v {
			out = append(out, v)
		}
	}
	return out
}

// checkScan iterates the database and checks C2: keys in order, once
// each, each with a value it held while the scan ran, and every key that
// held a value throughout present.
func checkScan(h *dsttest.Harness, w *dst.World, m *model, db *DB, reverse bool, fail func(string, ...any)) {
	from := m.now()
	w.Logf("scan: start (reverse %v), after op %d; the index holds %d keys", reverse, len(m.ops), db.index.Size())
	it := db.NewIterator(IteratorOptions{Reverse: reverse})
	type item struct {
		k  int
		id uint32
	}
	var items []item
	var prev []byte
	for ; it.Valid(); it.Next() {
		x := it.Item()
		if x == nil {
			break
		}
		k, ok := keyIndex(x.Key, m.cfg.keys)
		if !ok {
			fail("C3: a scan yielded a key never written: %q", x.Key)
			it.Close()
			return
		}
		if prev != nil && (bytes.Compare(prev, x.Key) >= 0) != reverse && !bytes.Equal(prev, x.Key) {
			fail("C2: scan (reverse %v) out of order: %q then %q", reverse, prev, x.Key)
		}
		if bytes.Equal(prev, x.Key) {
			fail("C2: scan yielded %q twice", x.Key)
		}
		prev = slices.Clone(x.Key)
		id, err := m.decode(k, x.Value)
		if err != nil {
			fail("C2: scan: %v", err)
			it.Close()
			return
		}
		items = append(items, item{k, id})
		w.Logf("scan: k%02d = %d", k, id)
	}
	w.Logf("scan: end, after op %d", len(m.ops))
	err := it.Err()
	it.Close()
	if err != nil {
		if errors.Is(err, ErrDBClosed) || errors.Is(err, wal.ErrClosed) {
			return // closed under it (close during merge)
		}
		if diskErr(err) {
			h.Sometimes("scan failed with a disk error")
			return
		}
		fail("C2: scan: %v", err)
		return
	}
	lo, hi := m.readWindow(from)
	seen := map[int]bool{}
	for _, x := range items {
		seen[x.k] = true
		ok := false
		for s := lo; s <= hi; s++ {
			ok = ok || m.states[s][x.k] == x.id
		}
		if !ok {
			fail("C2: a scan read k%02d = %d, but it held %v while the scan ran", x.k, x.id, valuesIn(m, x.k, lo, hi))
		}
	}
	for k := range m.cfg.keys {
		always := true
		for s := lo; s <= hi; s++ {
			always = always && m.states[s][k] != 0
		}
		if always && !seen[k] {
			fail("C2: a scan missed k%02d, which held a value throughout (%v)", k, valuesIn(m, k, lo, hi))
		}
	}
	h.Sometimes("scan checked")
}

func contractOpts(f fault.Mix) dsttest.Options {
	return dsttest.Options{Seeds: 200, Faults: f, FaultPhase: 5 * time.Second, RecoveryPhase: 3 * time.Second}
}

// logDir writes a directory's files and sizes to the event log, when
// $DST_LOGDIR is set (reading the directory is a scheduling point, so it
// would change the run: use it to debug a replay).
func logDir(w *dst.World, dir string) {
	if os.Getenv("DST_LOGDIR") == "" {
		return
	}
	es, err := w.FS().ReadDir(dir)
	if err != nil {
		return
	}
	var parts []string
	for _, e := range es {
		if info, err := e.Info(); err == nil {
			parts = append(parts, fmt.Sprintf("%s:%d", e.Name(), info.Size()))
		}
	}
	w.Logf("files in %s: %s", dir, strings.Join(parts, " "))
}

// errDiskSkip marks a read that failed with a disk error: nothing to check.
var errDiskSkip = errors.New("read failed with a disk error")

// diskErr reports a disk error (disk.full and disk.errors): ENOSPC or EIO.
func diskErr(err error) bool {
	return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EIO)
}

// pathOp is the operation of the *fs.PathError in err ("" if none).
func pathOp(err error) string {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		return pe.Op
	}
	return ""
}

// openRetrying opens the database, retrying while it fails with a disk
// error, as a supervisor restarting the process would (a full disk stays
// full until the faults stop).
func openRetrying(w *dst.World, opts Options) (*DB, error) {
	for {
		db, err := Open(opts)
		if err == nil || !diskErr(err) {
			return db, err
		}
		w.Sleep(20 * time.Millisecond)
	}
}

// readAllRetrying is readAll, retried while a read fails with a disk error.
func readAllRetrying(w *dst.World, db *DB, m *model) ([]uint32, error) {
	for {
		got, err := readAll(db, m)
		if err == nil || !diskErr(err) {
			return got, err
		}
		w.Sleep(5 * time.Millisecond)
	}
}
