# Deterministic simulation testing of rosedb

This fork (`prince776/rosedb`, branch `dst`, with `prince776/wal` branch
`dst` for its WAL) is meant to run rosedb under
[go-dst-kit](https://github.com/prince776/go-dst-kit): every goroutine,
lock, timer, clock read, random draw and file operation goes through a
`*dst.World`, real in production and simulated in tests, so a run is
decided by its seed and any failure replays exactly.

Status (2026-11-27): concluded. 11 rosedb bugs found (section 12), 4
reproduced on unmodified upstream with fixes on their own branches
(section 14), every check shown failing on a planted bug (section 15),
the baseline with every candidate fix on (section 16), and the
comparison with rosedb's issue tracker (section 17; 7 of the 11 not
reported before). How to run: section 18. Base commits: rosedb `ebb22b6`
(upstream main), wal `v1.3.8` (`d2a45e0`, what rosedb's go.mod pins).

Blind benchmark rule, kept: rosedb's and wal's issues and PRs were read
only after the sweeps and the reproductions (section 17).

## 1. rosedb's contract, from a caller's point of view

Sources: README ("Fast, bounded crash recovery", "Batch options which
guarantee atomicity, consistency, and durability"), `Options` and
`BatchOptions` doc comments, the `Batch` and `Merge` doc comments. Where
the docs are vague, my reading is marked *(interpretation)*.

Durability:

- **D1.** With `Options.Sync` true, or a batch committed with
  `BatchOptions.Sync` true: once the call returns nil, its effect
  survives any crash, of the process or of the machine.
- **D2.** With `Sync` false: once a write returns nil, it survives a
  crash of the process alone ("if it is just the process that crashes
  (machine does not) then no writes will be lost"). After a crash of the
  machine (power loss), "some recent writes may be lost": what survives
  is every write up to some point, never a later write without an
  earlier one *(interpretation: a prefix)*.
- **D3.** `DB.Sync()` returning nil makes every write acknowledged before
  it durable. A synced batch does too (D2's prefix plus D1).
- **D4.** `BytesPerSync`: once that many bytes have been written since
  the last sync, the writes so far are durable *(interpretation of
  "the number of bytes to write before calling fsync")*.
- `Close` is not a sync: nothing in the docs says it makes `Sync`-false
  writes durable, so Close followed by power loss is judged by D2 only.

Atomicity and errors:

- **A1.** A batch is all or nothing: after any crash, either every write
  of a committed batch is there or none is (none only where D1/D2 allow
  losing it). A batch a crash interrupted mid-Commit is all or nothing.
- **A2.** "If the batch fails, all the writes in the batch will be
  discarded": a Commit that returns an error has no effect, now or after
  a reopen. (Matters once I/O errors are modelled; see 3.)

Recovery:

- **R1.** Open succeeds after any crash. README: "The only items that may
  be lost are partially written records at the tail of the last file
  that was opened for writes."
- **R2.** After recovery the store keeps working: new writes are
  readable, durable per D1/D2, and survive later reopens.

Reads (live):

- **C1.** `Get`, `Exist`, and the other single-key reads are
  linearizable: they see every write that returned before they started,
  and nothing that wasn't written. Values are byte-exact.
- **C2.** Iterators and `Ascend`-style scans yield keys in order, once
  each, each with a value the key held while the scan ran. A batch is
  "not a transaction, it does not guarantee isolation", so a scan may
  see part of a concurrent batch; that is not checked.
- **C3.** A deleted key reads as not found; a key never written is never
  returned.

Merge:

- **M1.** `Merge` (with or without reopen) never changes what reads
  return; writes made while it runs are kept.
- **M2.** A crash at any point during Merge, during the reopen after it,
  or during the next Open's installation of merge output, leaves every
  durable write (D1-D3) intact, and Open succeeds (R1). Merge can't
  weaken durability that a write already had.

Exclusivity and lifecycle:

- **E1.** A second Open of a directory that is open returns
  `ErrDatabaseIsUsing`.
- **E2.** After `Close`, calls return `ErrDBClosed`; nothing reopens the
  database behind the caller's back. (AutoMerge's cron job calls
  `Merge(true)` concurrently with whatever the application does,
  including Close.)

Later (phase 2): TTL (a key with a TTL reads until its expiry by the
machine's clock, never after, including across restarts), and Watch.

Not promised, so not checked (noted only): detection of data damaged at
rest; behaviour when another process writes into the directory; callers
mutating a key slice after Put returns (rosedb keeps the caller's slice in
its index; see 9).

## 2. The simulated world

One simulated machine runs rosedb and its clients (rosedb is a library:
its callers live in its process, so a crash kills them mid-call). The
model of what was written lives outside the machine and survives crashes.

| Fault | In the contract? | go-dst-kit today |
|---|---|---|
| Goroutine interleavings (uniform, PCT) | yes | yes |
| Machine crash = power loss: unsynced data lost, first lost write torn, power loss inside an I/O call | yes (D1, D2, R1) | yes |
| Directory entries (create, rename, remove) lost unless the directory is fsynced; a crash keeps a prefix of them; rename atomic | yes | yes (one ordered journal across directories, as ext4/XFS) |
| Harsh (per-file, writeback) and ordered (data=ordered) write-back | yes | yes, per seed |
| Slow fsync (widens windows) | yes | yes (latency per seed; Gray slow disks) |
| **Process crash** (kill -9, panic, OOM): memory lost, page cache kept, a later power loss may still lose it | yes (D2) | **no**: every crash is a power loss |
| **File locks** (flock), released when the process dies | yes (E1) | **no** |
| Unsynced pages of one file written back out of order (a later page survives, an earlier one doesn't); file size surviving past its data (zeros) | yes (legal on writeback filesystems; R1, D2) | **no**: each file's unsynced writes survive as a prefix |
| I/O errors (EIO on write or fsync), full disk (ENOSPC) | yes (A2) | **no** |
| Clock offset and drift per machine | yes (TTL, phase 2) | yes |
| Wall-clock jumps | yes for TTL | no (approved limitation) |
| Data damaged at rest, misdirected writes, lying fsync | **no** (not claimed) | no (bit rot in the Todo) |
| Network faults, partitions, pauses | irrelevant (one process) | off |

mmap: neither rosedb v2 nor wal uses it (plain `os.File`, `ReadAt`,
`O_APPEND`), so the library's lack of mmap doesn't matter here.

## 3. Workloads

All on the one machine, against a model outside it. Per seed: `Sync`
true or false, `BytesPerSync` (0 or drawn), `SegmentSize` small (64KB to
1MB, so segments roll often), and value sizes from empty to about 100KB
(chunks split across wal's 32KB blocks), some near block boundaries. A
small key space (8 to 32 keys) so keys are overwritten and deleted often.
Values encode (key, writer, sequence) plus filler derived from them, so
every read is checked byte for byte.

- **Exact mode**: one writer (Put, Delete, Batch of puts and deletes with
  Commit or Rollback, synced or not, `DB.Sync`), 0 to 3 readers (Get,
  Exist, read-only batches, iterators, Ascend). The writer's order is the
  commit order, so the model knows the exact state after every write.
- **Concurrent mode**: 2 to 4 writers and readers; checked by
  linearizability within each incarnation and per-key rules across
  crashes (the commit order across writers isn't observable from outside;
  a white-box hook on it is phase 2).
- Features (`h.Feature`, so some seeds leave each out): Merge(false),
  Merge(true), a clean Close and reopen, Close racing with Merge(true) (as
  AutoMerge's cron does; see below), two Merge(true) at once (a cron
  firing during a manual merge), iterators held open across writes and
  merges.
- Each run: a 5s fault phase, then a recovery phase without faults in
  which the workload finishes, Merge(true) runs once, and the state is
  checked in full.

## 4. Checks, and how each will be shown to fail

Each check gets a planted bug behind a `dstbugs` build-tag switch (in the
fork, compiled out of normal builds), and a test asserting the sweep
catches it and passes without it. A check the real code already fails
counts as shown only once its fix exists and passes.

| Check | When | Contract | Shown to fail by |
|---|---|---|---|
| Open succeeds after every crash and every clean Close | each boot / reopen | R1 | real torn tails (expected, see 9); switch: Open treats a clean tail as corrupt |
| Recovered state is the state after a prefix of the writes, at least up to the last durable one (exact mode) | each boot | D1-D4, A1 | `skip-commit-sync` (Commit skips fsync with Sync on); `no-sync-on-rotate` (an old segment's tail lost while a newer one survives: not a prefix); `split-batch-fin` (the batch-end record written separately and applied without it) |
| Per key: the recovered value is from a write not superseded by a durable one; batches all or nothing (concurrent mode) | each boot | D1, D2, A1 | the same switches |
| Every acknowledged write survives a process crash | each boot after a kill | D2 | `buffer-until-sync` (wal keeps writes in memory until Sync) |
| Live reads linearizable, byte-exact, no garbage | end of each incarnation | C1, C3 | `async-index` (index updated after Commit returns); `delete-keeps-index` |
| Scans ordered, unique, values the key held | each scan | C2 | `iterator-skips-delete-check` |
| Merge changes nothing; crash in or after it loses nothing durable | each boot, end | M1, M2 | `merge-copies-stale` (no position check: old values resurrected); `mergefin-before-data` |
| Second Open fails while open | sometimes | E1 | `lock-always-succeeds` |
| No call succeeds on a closed DB, no reopen after Close | Close races | E2 | the real race (expected, see 9) |
| Recovery phase: Open, full state equals the model, a probe write survives a power loss, Merge(true) then reopen equals the model | final | R2, M1 | any of the above |

Coverage markers (`h.Expect`), so sweeps can't pass vacuously: crash with
a write in flight, recovery with a torn tail, write lost to power loss,
segment rolled, value spanning blocks, batch rolled back, Merge
completed, Merge interrupted by a crash, merge output installed at Open,
clean reopen, process crash (once modelled).

## 5. Library gaps and proposals

New API, fault classes and laws need approval (checkpoint 5); these are
proposed now so phase 1 can be planned.

1. **Process crash distinct from power loss** (new fault class, new law).
   `Machine.Kill()`: the process dies (goroutines stop, handles go stale,
   file locks are released) but the page cache survives: every completed
   write stays visible after restart, and stays unsynced, so a later power
   loss can still lose it. The nemesis makes each crash a kill or a power
   loss by a per-seed share (some seeds all kills, some all power loss).
   Options: `Faults.Kill` beside `Faults.Crash`, or a share inside
   `Crash`. Law `[kill-keeps-cache]`. Generic: most production crashes
   are process crashes, and "recovered from page cache, acted on it, then
   lost it to power loss" is a classic storage and consensus bug (it
   applies to raft's log store too).
2. **Advisory file locks** (new API). An optional `FS` capability, e.g.
   `dst.LockFile(fsys, name) (unlock func() error, err error)`, exclusive,
   non-blocking (`EWOULDBLOCK` when held, also for a second open in the
   same process, as flock does); in simulation released on unlock, close,
   kill and crash; in the real World `flock(2)` (unix; an unsupported
   error elsewhere), no dependencies. Laws `[lock-exclusive]`,
   `[lock-dies-with-process]`. Generic: LevelDB, Pebble, Badger and bbolt
   all keep a LOCK file.
3. **dstmigrate learns file I/O** (tool, not public API): `os.OpenFile`,
   `Open`, `Create`, `Stat`, `Mkdir(All)`, `ReadDir`, `Remove(All)`,
   `Rename`, `ReadFile`, `WriteFile` become the World's FS, `*os.File`
   becomes `dst.File`. Raft's phase 1 item 3 needs the same.
4. **Out-of-order write-back within a file** (fault, later): in harsh
   mode, a file's lost writes may leave holes at page granularity, and a
   file's size may survive past its data (reads as zeros). Extends
   `[crash-explores]`.
5. **I/O errors and a full disk** (fault class, later): EIO on write and
   fsync (with Linux's semantics: after a failed fsync the dirty data may
   be gone), ENOSPC on write. Raft's phase 1 item 5 needs the same; one
   design for both.

Not proposed: a deterministic `sync.Pool` (rosedb's pooled batches each
carry their own ID generator, so which pooled batch a call gets decides
whether two batches share an ID; in simulation that choice follows the Go
runtime, not the seed: noted as a weakness); a `WalkDir` helper (the
harness can recurse over `ReadDir`).

## 6. The migration

- **wal**: `Options.World` (nil: the real World); `os` calls to the
  World's FS (gap 3), `sync` locks to `dst`.
- **rosedb**: `Options.World`, passed down to wal; locks, the watcher
  goroutine and `DeleteExpiredKeys`'s goroutine, select and context
  through dstmigrate; `time.Now` (TTL, expiry) to `w.Now()`;
  `utils.DirSize` over the World's FS; the lock file through gap 2.
- **Batch IDs**: rosedb uses `bwmarrin/snowflake`, which reads the wall
  clock (and spins on it when 4,096 IDs fall in one millisecond, which
  would hang a simulation). A fork-local generator with the same layout
  and the same per-batch-object state, on the World's clock;
  `snowflake.ParseBytes` stays for decoding.
- **AutoMerge**: `robfig/cron` runs its own goroutines and timers. Not
  migrated: the simulation leaves `AutoMergeCronExpr` empty and a
  workload goroutine calls `Merge(true)` at random times, which is what
  the cron job does (cron's `Stop` doesn't wait for a running job either).
- **Real-World paths**: a World's FS is rooted and takes relative names,
  and rosedb's merge directory is a sibling of `DirPath`. With no World
  given, rosedb roots a real World so that absolute and relative
  `DirPath`s keep working.
- Scripted in `.dstmigrate/` of each fork (as raft's), so it reruns from
  the base commits. Upstream tests must pass on the real World (they pass
  today: rosedb 70s, wal 41s).

## 7. Phase 1, in order

1. The migration, a no-fault smoke sweep (many seeds, determinism
   checked), upstream tests on the real World. (Checkpoint 2.)
2. The base workload and the checks of section 4 under the faults the
   library already has (power-loss crashes, torn writes, power loss in
   I/O, harsh and ordered, slow fsync), each check shown to fail. This is
   the least needed to observe any fault; richer scenarios wait for
   phase 2.
3. Process crashes (gap 1).
4. File locks (gap 2) and the exclusivity check.
5. I/O errors and a full disk (gap 5), with raft.
6. Out-of-order write-back (gap 4).

## 8. Known weaknesses (so far)

- Batch-ID collisions depend on `sync.Pool`, not the seed (section 5).
- The commit order across concurrent writers isn't observed (black box),
  so concurrent mode checks per key, not prefixes across keys.
- Plain memory races aren't interleaved by the simulator; real-World
  tests run with `-race` as well.

## 9. Suspicions from reading the code (not confirmed by any sweep)

Written down before any sweep, so that what the sweeps find can be told
apart from what reading predicted. The workload is driven by the
contract, not by this list.

- No directory is ever fsynced (new segments, merge output, renames):
  D1 at risk for writes in a new segment.
- Merge output (last data segment, hint file, merge-finished file) is
  never fsynced, and the next Open installs it over synced originals: M2
  and D1 at risk under power loss; an empty or torn merge-finished file
  makes Open fail.
- Recovery doesn't truncate a torn tail: the reader returns a CRC error
  (or reads past the block) and Open fails (R1), except when the tear
  falls on a chunk boundary.
- `BytesPerSync` is never applied: rosedb writes through `WAL.WriteAll`,
  which ignores it (D4).
- `Merge(true)` clears `mergeRunning` before its reopen phase, and Close
  waits only on that flag: Close can run, then Merge reopens the files
  (E2); two Merge(true) can overlap, one deleting the other's output.
- Iterators read `db.dataFiles` without `db.mu` and keep positions from
  before a `Merge(true)`.
- During recovery an expired record deletes its key from the index even
  when its batch never finished (TTL, phase 2).
- The index keeps the caller's key slice (`record.Key = key`), so a caller
  that reuses its buffer after Put changes the index under it (not a
  documented promise either way: a contract question).

## 10. Decisions (Prince, 2026-11-27)

1. With `Sync` false, power loss loses a prefix of recent writes, never a
   later write without an earlier one (D2 as written).
2. `BytesPerSync` is a promise (D4): check it, classify the result.
3. Build on go-dst-kit's `adopt/rosedb`, each with a law and a test that
   fails by hand: `Faults.Kill` (a process crash keeping the page cache,
   a class separate from `Crash` so raft's seeds don't change), advisory
   file locks, and dstmigrate's `os` file I/O (generic: raft's snapshots
   reuse it).
4. Later: out-of-order write-back, then EIO and ENOSPC, the latter
   designed with the raft coordinator before building.
5. Reusing a key buffer after Put is outside the sweeps: an API hazard,
   written up separately.
6. Push the forks' `dst` branches (rosedb, wal), not go-dst-kit.
7. Don't move to guided exploration.

## 11. Phase 1 item 1: the migration, as built

- **wal** (`prince776/wal`, `dst`, from v1.3.8): `Options.World`; with
  none, the real World rooted at DirPath's parent (rooted at the volume,
  os.Root refuses absolute symlinks such as macOS's `/var`). `os` calls
  go to the World's FS, locks are `dst`'s. `.dstmigrate/run.sh` reruns
  dstmigrate and `manual.py` from v1.3.8 and reproduces the tree.
  Upstream tests pass on the real World (45s).
- **rosedb** (`dst`, from ebb22b6): as section 6. The lock file is
  gofrs/flock on the real World and none in a given World until item 4.
  `Watch()` returns `dst.Chan` (`.Raw()` in production). `index` and the
  root package are `//dst:simulated`; dstlint reports nothing in package
  code. Upstream tests pass on the real World (72s; 70s before). The
  migration reruns from ebb22b6 and reproduces the tree. go.mod points
  wal at the fork; a `go.work` (not committed) points at local checkouts.
- **Smoke sweep** (`TestDSTSmoke`, `dst_smoke_test.go`): one writer,
  two readers, merges with and without reopen, clean reopens, batches
  committed or rolled back, values up to 70KB (across wal's 32KB
  blocks), 256KB segments; no faults. 1,000 seeds pass (20 run twice for
  determinism): 1h23m simulated in 2m17s, 115M steps. The only failures
  while writing it were the workload's (a batch larger than a segment,
  which wal refuses before writing).

go-dst-kit findings (branch `adopt/rosedb`):

| Finding | Fix |
|---|---|
| dstmigrate didn't rewrite `os` file I/O | rewrites `os`/`ioutil` calls and `*os.File`; reports what has no World equivalent; test fails when the rewrite is disabled |
| The real World's files reported `Name()` as the root's path joined to the name, so `Remove(f.Name())` failed on the real World but worked in simulation | Name is the name as opened; FS contract check `fs/name-as-opened` (failed on the real World before the fix) |
| Strict identity checks read goroutine IDs through `runtime.Stack` (2µs, under the runtime's global print lock): a determinism-checked seed cost about 35x a plain one, and 92% of CPU was `runtime.Stack` | identity from the g pointer (assembly on amd64 and arm64, 2-4ns), law `[goid-identifies]` tested both ways; 40 all-strict seeds 177s -> 8s |

## 12. Findings

Each with a replay, the mechanism, and a classification (rosedb bug,
harness bug, or a misreading of the contract).

### 12.1 Synced writes lost: new segment files' directory entries are never fsynced (rosedb bug, D1)

With `Sync` on, every Put fsyncs its segment file before returning. But
neither wal nor rosedb ever fsyncs a directory, so the directory entry of
a segment created by a roll (wal's `rotateActiveSegment`), by
`OpenNewActiveSegment` (merge) or by the first Open is not durable. A
power loss can remove the file, and with it every synced write it holds.

- Found by: `TestDSTContract` (no faults; the final power loss after the
  quiet run), seeds 1, 3 and 5 of the first sweep. Seed 5 (`Sync` on,
  harsh write-back): before the power loss the directory held segments 1
  to 9 (all synced); after it, segments 1 to 4. The crash kept a prefix
  of the never-synced directory journal. 1,099 of 2,004 acknowledged,
  synced writes were lost.
- Minimal: `TestNewSegmentDirSync` (`dst_bugs_test.go`, `-tags
  dstbugs`): 64 synced 4KB puts into 64KB segments, then a power loss.
  Upstream rosedb loses synced puts on 18 of 40 seeds (34 of 64 in the
  first); with the candidate fix (`DSTFIX=segment-dir-sync`: the WAL
  fsyncs the directory when it creates a segment) all 40 keep every one.
- Classification: rosedb (wal) bug, against D1. It needs POSIX's rule
  that a new name is durable only after its directory is fsynced, which
  the simulated disk's harsh mode follows (XFS-like, ext4
  `data=writeback`); the ordered seeds (ext4's default `data=ordered`,
  where a file's fsync commits the journal with the entry in it) don't
  show it. How often real filesystems lose the entry varies; LevelDB and
  RocksDB fsync the directory after creating files for this reason.
- Replay: `go test -tags dstbugs -run TestNewSegmentDirSync -v .`

### 12.2 Merge output is never fsynced, then installed over synced data (rosedb bug, R1, D1, M2)

`Merge` writes the merged data, the hint file and the merge-finished
marker with `Sync` off and never fsyncs them (wal's `Close` doesn't
sync). The next reopen (`Merge(true)`, or the next Open) removes the
original segments, all synced, and renames the merge output into place.
A power loss then keeps the renames but loses the output's data.

- Found by: `TestDSTContract` with finding 1's fix on (dstbugs build),
  seeds 1, 3 and 5, at the final power loss after the quiet run's
  `Merge(true)` and `DB.Sync`. Seed 5: before the power loss
  `MERGEFIN` 11 bytes, `HINT` 273, merged `SEG1` 185,942; after it
  `MERGEFIN` 0, `HINT` 139, `SEG1` 33,021. Open fails (`EOF`: reading the
  empty merge-finished marker); were it to open, synced data would be
  gone.
- Minimal: `TestMergeOutputDurable` (dstbugs): synced puts, `Merge(true)`,
  `DB.Sync`, power loss. With finding 1 fixed, upstream fails 19 of 40
  seeds (Open: `EOF`); with the candidate fix (`merge-sync`: sync the
  merge output and the marker before it counts as finished, and the data
  directory after installing it) none.
- Classification: rosedb bug. It needs harsh write-back as well (the
  renames survive, the data doesn't), and the same filesystem caveat as
  12.1 applies, more weakly: ext4 `data=ordered` without `auto_da_alloc`
  on a rename over a removed file can do the same.

### 12.3 A torn write at the end of the log makes Open fail (rosedb bug, R1)

Recovery reads the WAL to its end and fails on the first chunk whose CRC
doesn't match. A power loss that tears the last (unsynced) write leaves
exactly that, so Open returns `invalid crc` instead of dropping the
partial record, as the README promises ("The only items that may be
lost are partially written records at the tail").

- Found by: `TestDSTCrashesFixed` (findings 1 and 2 fixed), 3 of 200
  seeds (2, 6, 7). Seed 2: power loss inside a write, `torn=true`; at
  restart Open fails with `invalid crc, the data may be corrupted`.
- Minimal: `TestTornTailOpens` (dstbugs): `Sync` off, 40 puts, `DB.Sync`
  after 10, power loss. Upstream fails 19 of 100 seeds (37 tore a write;
  a tear on a chunk boundary, or inside a multi-block record, reads as
  the end of the log and passes); with the candidate fix
  (`truncate-torn-tail`: a chunk running past the end of the file reads
  as a CRC error, and recovery truncates the active segment there) none,
  and what survives is a prefix holding every synced put.
- From reading, not yet seen: a tear inside a chunk's 7-byte header makes
  the reader use stale buffer bytes as the length and can slice past the
  32KB block (a panic in Open, not an error). The fix covers it.
- Classification: rosedb (wal) bug.

### 12.4 Iterators race with Merge(true): keys silently missing, or scans failing (rosedb bug, C2)

`NewIterator` clones the in-memory index and reads values through the
cloned positions, without `db.mu`. `Merge(true)`'s reopen, holding
`db.mu`, replaces the index with an empty one and reloads it from disk
(I/O, so other goroutines run meanwhile), and replaces the segments. So:

- an iterator created during the reload clones an empty or partly loaded
  index: keys that exist are silently missing from the scan, with no
  error;
- an iterator created before keeps positions into segments the merge
  removed or replaced: it fails with `segment file N.SEG not found`.

AutoMerge runs `Merge(true)` in the background on a schedule, so any
application's scans are exposed.

- Found by: the no-fault contract sweep with findings 1 to 3 fixed
  (dstbugs build), 9 of 100 seeds: 8 scans failed (`segment file 33.SEG
  not found`, ...), and seed 64 missed a key. Seed 64's log: earlier
  scans saw the index hold 3 keys; the failing one started 14ms into a
  `Merge(true)` and saw 0, so it yielded nothing while k02 held a value.
  (It showed first under a planted bug that changed the timing, then
  without it.)
- Minimal: `TestIteratorDuringMerge` (dstbugs): 8 keys that always exist,
  a merger looping on `Merge(true)`, a scanner. Upstream fails 40 of 40
  seeds; with the candidate fix (`iterator-merge-safe`: clone the index
  under `db.mu`, and read each key's current position under `db.mu`) none.
- Classification: rosedb concurrency bug. Missing keys break C2 outright.
  A scan failing with an error is only a contract question in principle
  (rosedb promises nothing about iterators and merges), but a read that
  fails on a healthy database because a background job ran is a bug for
  any user, and the same race causes both.
- The fix's caveat: an iterator opened while the same goroutine holds a
  write batch (which holds `db.mu`) would now deadlock; upstream allows
  that today.
- The fix's first version was wrong, and the sweeps caught it: it held
  `db.mu.RLock` across all of `NewIterator`, whose `skipToNext` takes
  `RLock` again. A recursive read lock deadlocks as soon as a writer
  waits between the two (Go's RWMutex, which `dst.RWMutex` models, makes
  new readers wait behind a waiting writer): "the quiet run never
  finished" on seeds 5, 17, 21 of the fixed contract sweep. Now the lock
  covers only the index clone.
- The default build's sweeps pin the iterators feature off, so they stay
  green; the dstbugs sweeps check scans with the fix on.

### 12.5 Close racing a merge installs an empty merge: every merged key lost (rosedb bug, R2/D1)

`Close` means to wait for a running merge (`// wait for any running merge
operation to complete`), and `doMerge` refuses a closed database, so a
Close during a merge is a path upstream supports; AutoMerge's cron runs
merges that any Close can meet. But `Close` reads `mergeRunning` without
`db.mu`, and `doMerge` sets it under `db.mu`, so a check-then-act race
remains:

1. The merger takes `db.mu` (Close has already read the flag as 0), sets
   the flag, rotates the log, unlocks; then it opens the merge directory
   (I/O, so other goroutines run).
2. `Close` takes `db.mu` and closes the WAL. `wal.Close` empties its list
   of older segments.
3. The merger builds its reader now: no segments at or below the one it
   rotated out. It reads EOF at once, writes an empty merge output and
   MERGEFIN, and returns nil.
4. The next `Open` sees MERGEFIN, removes every merged segment and
   installs the empty output: every key written before the merge is gone,
   synced or not, with no error anywhere.

A second form: `Merge(true)` clears the flag when `doMerge` returns, then
takes `db.mu` again to install the output and reopen the files. A Close
in that gap lets it reinstall files and reopen the WAL on a closed
database, under the feet of the next instance.

- Found by: the default no-fault contract sweep (TestDSTContract), seeds 58
  and 190 of 200 before go-dst-kit 1b170f1 (whose identity change moved
  every schedule; after it the same sweep passes all 200, so the window
  is narrow in the contract workload): after a clean reopen all keys read as missing (seed 58:
  `read [0 0 0 0 0], want [1123 1118 1127 1125 1126]`). Both seeds have
  "close during merge" on; in seed 58 the writer's Close overlapped a
  `Merge(false)` that returned nil.
- Harness ruled out:
  - The model treats a merge as changing nothing, and a clean reopen must
    read the last state (R2). Every op was acknowledged before the Close;
    the merge result doesn't matter to the model, so a merge that fails
    is fine and one that loses data isn't.
  - The race is in the API as documented: `Close` claims to wait for a
    running merge, and the feature mirrors AutoMerge (the merger holds no
    lock the writer waits for). With the feature off, the merger holds a
    shared lock for each merge and no seed failed.
  - The second instance isn't a simulation artefact: in the real World
    `Close` releases the flock, so the next `Open` gets it while the old
    instance's merge still runs. (The simulated World now has the same
    locks: dst.LockFile.)
- Minimal: `TestCloseDuringMerge` (dstbugs): 16 synced keys, then cycles
  of a Merge racing a Close and an Open, with a writer putting other keys
  (so the merger waits for `db.mu`, as it did behind a commit in seed 58);
  every key must read after each reopen. Upstream loses synced keys on 9
  of 40 seeds (and 7 merges fail with `file already closed`: the reader
  built before the Close, harmless); with the fix, 0 of 40, and no merge
  errors but `ErrDBClosed`. Without the writer, upstream passed: the
  window needs the merger queued on `db.mu`.
- Replayed (seed 4 of the probe, debug logs): Close closes the files with
  `mergeRunning` 1; the next instance opens, its index from the hint file
  (all 16 keys in merged segment 1); the old merge builds its reader on
  the closed WAL (empty), marks itself finished at once (MERGEFIN 8) into
  `db-merge`, beside the new instance; that instance's next Open removes
  segments 1 to 8 and installs the empty merge. key00 is gone.
- Candidate fix `close-waits-merge`: Close waits for the flag under
  `db.mu` (unlocking while it sleeps), so no merge starts between its
  check and closing the files; `Merge(true)` returns `ErrDBClosed` instead
  of installing on a database closed since `doMerge` (the next Open
  installs the finished merge).

### 12.6 BytesPerSync does nothing (rosedb bug, D4)

`Options.BytesPerSync` "specifies the number of bytes to write before
calling fsync". rosedb passes it to the WAL, but every rosedb write is a
batch (`Put` and `Delete` build one; the comment there says the WAL "will
be synced to disk according to the DB options"), every batch is written
with `wal.WriteAll`, and `WriteAll` ignores BytesPerSync by its own
documentation ("it will not sync the segment file based on wal.options,
you should call Sync() manually"); the WAL applies it only in `Write`,
which rosedb never calls. So with Sync off nothing is synced until a
segment rolls or the application calls `DB.Sync`, however many bytes
were written: a power loss can take everything since then, which the
option exists to bound.

- Found by: the crash sweep with every known fix on (TestDSTCrashesFixed),
  seeds 11, 32, 37 of 200, all with `sync=false` and BytesPerSync on
  (52, 26, 31KB). Seed 32: a `Sync=false` batch of 26KB of values was
  owed a sync (the model counts key and value bytes only, fewer than the
  WAL writes), and a power loss recovered the state before it.
- Harness ruled out:
  - The model's byte count is conservative per write (key and value
    bytes, not chunk bytes) and restarts at every point it knows was
    synced. It did not restart when a segment rolled, which a WAL
    counting from its last sync would, so it could expect a sync too
    early; it now does (`model.rolled`: the roll's sync makes every
    earlier op durable, and the count restarts from the op that rolled).
    Merge rotations also sync, so the writer's check of the active segment
    id is a safe signal.
  - The option is documented as an fsync promise, and decision 2 made it
    one to check.
- Minimal: `TestBytesPerSync` (dstbugs): 64 puts of 1KB, Sync off,
  BytesPerSync 4KB, then a power loss; all but the last 4 puts must
  survive. Upstream fails 33 of 40 seeds (seed 1 kept 37 of the 60 owed);
  with the candidate fix, 0 of 40.
- Candidate fix `bytes-per-sync`: `Batch.Commit` counts the chunk bytes it
  wrote since its last sync and syncs once they reach BytesPerSync.
- A plain reading of the code would have found this; DST found it
  because the check was written from the option's documentation, not
  from the code.
- Re-checked 2026-11-28 (guided-exploration testbed, branch `guided`
  ffe1c29): the model's D4 count above was not conservative. It counted
  from its own last durable point, while rosedb counts its (larger)
  chunk bytes from its own last sync, so after rosedb synced and
  restarted its count the model could claim later ops durable that
  rosedb owed nothing. The sound rule: if the model's bytes over ops
  a..i since Open reach BytesPerSync, rosedb synced at some op in a..i,
  so op a is durable (op i need not be). Replayed on this commit's
  go-dst-kit (8c1fe23) with that rule and fixes 1-5: seeds 32 and 37
  still fail, and pass with `bytes-per-sync`; seed 11 passes (it was the
  model's false positive). `TestBytesPerSync` is sound as it stands (all
  but the last 4KB of puts must survive). The finding stands. The rule
  is in `guided`'s `dst_test.go` (`model.acked`,
  `TestModelBytesPerSyncWindow`); this branch's model still has the old
  count.

### 12.7 Open installs the hint file of a merge that didn't finish (rosedb bug, R1/D1)

A merge writes its output to `<dir>-merge` and writes MERGEFIN last; Open
installs a merge only up to the segment MERGEFIN names. But
`loadMergeFiles` copied the merge directory's hint file into the data
directory unconditionally, even with no MERGEFIN, though
`getMergeFinSegmentId` says such a merge "is not completed" and the
directory should be removed. And a MERGEFIN created but not yet written
made `getMergeFinSegmentId` fail with EOF, so Open failed for good.

So a merge that didn't finish (the process killed, a power loss, or the
merge returning an error) left its hint file installed over the live one.
The live MERGEFIN, from the merge before, stays: Open skips the merged
segments and trusts hint entries that point into segments never
installed. Keys read stale values, wrong bytes, or nothing.

- Found by: crash sweeps with fixes 1 to 6 on, seeds 81 and 124 of 200
  (seed 124: a power loss tore `db-merge/000000001.HINT` of an unfinished
  merge; Open installed it and failed with invalid crc).
- Minimal (sim): `TestUnfinishedMergeHint`, process kills only (nothing
  lost or torn): upstream fails 10 of 40 seeds (7 keys wrong or missing, 3
  Open failing with EOF); with the fix, 0 of 40.
- Upstream reproduction: `fix/unfinished-merge-hint` (section 14).
- Candidate fix `merge-unfinished-discarded`: a merge without a complete
  MERGEFIN is discarded whole; and the install moves the hint file before
  MERGEFIN, so a merge directory without MERGEFIN never holds anything an
  interrupted install still needs. (Without the reorder the fix would
  lose a case upstream completes by accident: a crash between moving
  MERGEFIN and moving the hint file.)

### 12.8 A finished merge left uninstalled is removed non-atomically (rosedb bug, D1)

`Merge(false)` leaves its finished output in the merge directory, for the
next Open to install. If another merge starts first, `openMergeDB` removes
the directory with `RemoveAll`: file by file, with no directory sync, and
MERGEFIN not first. A power loss in the middle can keep MERGEFIN and lose
the hint file (or a segment). Open then installs the merge: it removes the
merged originals, keeps the old hint file, and recovery skips the
segments MERGEFIN covers. Keys whose latest record is only in the new
merged segment vanish.

- Found by: crash and kill sweeps with fixes 1 to 7 on, seed 159 of 200:
  at boot `db-merge` held MERGEFIN and SEG but no HINT; k14 was lost.
- Candidate fix `merge-dir-remove-safe`: remove MERGEFIN and sync the
  merge directory before removing the rest. Seed 159 passes with it.
- No upstream reproduction: like findings 1 and 2, the cause is an
  unsynced directory change surviving a power loss in part, which a real
  filesystem shows only under a power-cut tool.

### 12.9 A Merge(true) that fails while reloading leaves the database serving a broken index (rosedb bug, C1; disk errors)

`Merge(true)`, holding `db.mu`, closes the files, installs the merge,
reopens the files, replaces the index with an empty one and reloads it.
If the reload fails (EIO reading the hint file), Merge returns the error,
but the database stays open on the empty or partial index: every later
read of a key the reload didn't reach returns ErrKeyNotFound, and writes
go on.

- Found by: the 50-seed disk-error sweep (section 16), seed 3: a
  `Merge(true)` failed with EIO reading `db/000000001.HINT`; the quiet run
  then read 10 of 13 keys as missing, with no crash.
- Not fixed (out of the agreed scope for disk errors). A fix must either
  build the new index aside and swap it in only once loaded, or mark the
  database failed so that every call returns the error until it is
  reopened.

### 12.10 After a failed fsync the WAL appends on (rosedb/wal bug: fsyncgate, D1/R1; disk errors)

On Linux a failed fsync drops the file's unsynced pages for good, and
the next fsync succeeds. The WAL doesn't react: after an fsync fails
(here, by the timing, the one in a merge's rotation of the active
segment), it keeps appending in the same segment, later synced commits
succeed and are acknowledged, and after a power loss the dropped region
is a hole in the middle of the log. Recovery stops there: with
`truncate-torn-tail` every acknowledged write after the hole is cut off;
upstream fails Open with invalid crc. This is the mistake PostgreSQL made
until 2018.

- Found by: the disk-error sweep, seed 2 (and seed 4 in a replay moved by
  logging): an fsync failed with EIO at 19ms (seed 2) / 23ms (seed 4); the
  recovered state was 2 (seed 2) / 20 (seed 4) where everything through
  213 / 113 was acknowledged durable.
- Not fixed (scope). The safe responses are to stop (fail every later
  write until the database is reopened, as PostgreSQL now panics) or to
  rewrite the data into a new segment before acknowledging anything else.

### 12.11 Re-running an interrupted merge install deletes the segments it installed (rosedb bug, D1/R2)

`loadMergeFiles` installs a merge by, for each segment up to MERGEFIN's,
removing the original and renaming the merged file in, then moving
MERGEFIN and the hint file. If that stops part way (a crash during
`Merge(true)`'s install or Open's), the merge directory still holds
MERGEFIN, so the next Open runs it again: it removes the data directory's
segment, which is now the merged one, finds nothing to rename, and the
hint file then points into a segment that is gone. Upstream's code marks
the spot ("will have bug here if continue, check it later.todo").

- Found by: the disk-error sweep, seed 4 (the fault that mattered was a
  power loss during `Merge(true)`'s install): `after Open: get k02:
  segment file 1.SEG not found`.
- Candidate fix `merge-install-idempotent`: replace an original segment
  only while the merge directory still holds its replacement. Seed 4
  passes with it.
- Already reported upstream (section 17): rosedb#350 and PR #348.

### Candidate fixes so far

All behind `DSTFIX` in the dstbugs build (`knownFixes` in
`dst_bugs_test.go`); the default build is upstream's behaviour.

| Fix | Where | What |
|---|---|---|
| `segment-dir-sync` | wal `openSegmentFile` | fsync the directory when a segment is created |
| `merge-sync` | rosedb `doMerge`, `loadMergeFiles` | sync the merge output and marker before it counts as finished; sync the data directory after installing it |
| `truncate-torn-tail` | wal `readInternal`, rosedb `loadIndexFromWAL` | a chunk past the end of the file is a CRC error; in the active segment, recovery truncates there |
| `iterator-merge-safe` | rosedb `NewIterator`, `skipToNext` | clone the index under `db.mu`; read each key's current position under `db.mu` |
| `close-waits-merge` | rosedb `Close`, `Merge` | check for a running merge under `db.mu`; `Merge(true)` doesn't install on a closed database |
| `bytes-per-sync` | rosedb `Batch.Commit` | count the chunk bytes written since the last sync; sync at BytesPerSync |
| `merge-unfinished-discarded` | rosedb `loadMergeFiles`, `getMergeFinSegmentId` | a merge without a complete MERGEFIN is discarded; install the hint file before MERGEFIN |
| `merge-dir-remove-safe` | rosedb `openMergeDB` | before removing a merge directory, remove its MERGEFIN and sync the directory |
| `merge-install-idempotent` | rosedb `loadMergeFiles` | replace an original segment only while the merge directory holds its replacement |

### Test layout (Prince's convention from raft)

- Default build: `TestDSTSmoke`, `TestDSTContract` (no faults) and
  `TestDSTKills` (process kills), on upstream's behaviour, avoiding what
  the known bugs break: no final power loss and no power-loss crashes
  (findings 1, 2, 3, 8), no iterators beside merges (4), no Close racing a
  merge (5).
- dstbugs build: one dedicated test per finding, failing on upstream and
  passing with its fix (`TestNewSegmentDirSync`, `TestMergeOutputDurable`,
  `TestTornTailOpens`, `TestIteratorDuringMerge`, `TestCloseDuringMerge`,
  `TestBytesPerSync`, `TestUnfinishedMergeHint`; findings 8 and 11 rest on
  their seeds, 9 and 10 are classified only); the full sweeps with every
  known fix on (`TestDSTContractFixed`, `TestDSTCrashesFixed`,
  `TestDSTKillsFixed`, `TestDSTDiskErrors`); and `TestDSTChecksCatchBugs`,
  each check against the bug planted for it.

## 13. API hazards (outside the sweeps)

### 13.1 The index keeps the caller's key slice

`Batch.Put` stores the caller's `key` slice in the record, and `Commit`
puts that same slice into the in-memory index (`index.Put(record.Key,
...)`); watch events carry it too. Nothing copies it. A caller that
reuses its key buffer after `Put` returns (a loop formatting keys into
one `[]byte`, a pooled buffer) changes the key under the index: the
written key reads as not found, and the buffer's new contents, never
written, read the old value. The B-tree's order can break too (a key
changed in place no longer sorts where it sits), which can misplace
later inserts and lookups.

`TestKeyBufferAliasing` (`dst_hazard_test.go`, real World) shows it:
after `Put("key-a")` and overwriting the buffer with `"key-b"`, `Get("key-a")`
is not found and `Get("key-b")` returns key-a's value.

rosedb's docs say nothing either way. Go's convention for `[]byte`
arguments (`io.Writer`: "must not retain p") would make it rosedb's to
copy; Badger documents the opposite (don't modify until the transaction
commits) and bbolt says keys must stay valid for the transaction's life.
Prince's decision: outside the sweeps (the workload never reuses a
buffer). The values are retained the same way until Commit
(`record.Value`), which only matters for user batches between `Put` and
`Commit`. Possible upstream note: copy keys in `Commit`, or document it.

## 14. Upstream reproductions

Each on its own branch of `prince776/rosedb`, based on upstream main at
`ebb22b6` (the commit this fork started from), with no go-dst-kit or DST
code: a plain Go test in rosedb's style on the real filesystem
(`t.TempDir()`), failing on unmodified upstream (rosedb `ebb22b6`, wal
`v1.3.8`) and passing with the fix. Upstream's full test suite passes on
every branch.

| Finding | Branch | Test | Unmodified upstream | With the fix |
|---|---|---|---|---|
| 7 | `fix/unfinished-merge-hint` | `TestDB_Merge_Unfinished_NoMergeFinFile`, `_EmptyMergeFinFile`: an installed merge, half the keys overwritten, a second merge's output left with its MERGEFIN removed (or emptied) | 500 of 1000 keys don't read their latest value; with an empty MERGEFIN, Open fails with EOF (deterministic) | pass |
| 5 | `fix/close-during-merge` | `TestDB_Merge_CloseBetweenMergeCheckAndLock`: two test hooks, nil outside tests (their own first commit), start a merge exactly between Close's check and its lock | all 1000 keys lost, 10 of 10 runs with `-race` | 10 of 10 pass, with and without `-race` |
| 3 | `fix/torn-tail`, with `prince776/wal` `fix/torn-tail` | `TestDB_Open_TornLastWrite` (the log's last 20 bytes cut), `TestDB_Open_TornLastWriteHeader` (a 40000-byte value of 0xff bytes, then a put cut 3 bytes into its header) | Open fails with `invalid crc` (every run); with the torn header, Open panics: `slice bounds out of range [:72837] with capacity 32768` | pass |
| 6 | `fix/bytes-per-sync` | `TestDB_BytesPerSync_Fsyncs` (Linux, needs strace): the test reruns itself under `strace -f -e fsync,fdatasync`, writing 256 values of 1KB with Sync off and BytesPerSync 4KB | 0 fsyncs (3 of 3 runs, Ubuntu 22.04 arm64 container) | 64 fsyncs, one per 4KB (3 of 3) |

The wal branch `fix/torn-tail` (on `v1.3.8`) adds the bounds checks in
`readInternal` and `TruncateActiveSegment`; its `TestWAL_TornHeaderStaleLength`
panics on `v1.3.8` and passes on the branch, and `TestWAL_TornTail` covers
the truncation. The rosedb branch's go.mod replaces the wal module with
it; that is how the two pair.

Findings 1, 2 and 8 (missing directory or file syncs) need a power cut to
show on a real filesystem, which a plain test can't make; they rest on
the simulation evidence and the code locations in section 12. Findings
4, 9 and 10 have no upstream branch (4: not chosen; 9 and 10: disk errors,
classified only).

## 15. Every check against a planted bug

`TestDSTChecksCatchBugs` (dstbugs), 100 seeds per plant (300 for the R1
entry), every known fix on (the last complete run, 2026-11-27, before
findings 8 and 11's fixes were added; `db-sync-noop` from its own rerun
after the quiet run gained writes). Each plant must fail some seeds, and
some of those by the check it is meant for.

| Plant (where) | Check meant to catch it | Seeds failed | By that check | Caught otherwise |
|---|---|---|---|---|
| `skip-commit-sync` (a synced commit skips its fsync; rosedb#344's bug) | D/A, recovery prefix after a crash | 54 | 54 | |
| `index-without-batch-end` (recovery applies a batch without its end record) | A1 via D/A | 4 | 4 | |
| `no-sync-on-rotate` (wal: a rolled segment isn't synced) | D3: D/A, or Open refusing damage in an older segment (R1) | 13 | 13 (10 R1, 3 a key pointing at a missing segment) | |
| `buffer-until-sync` (wal: appends held in memory until Sync) | D2: D/A after a kill | 27 | 27 | |
| `db-sync-noop` (DB.Sync does nothing) | the power-loss final, reported by the boot check after it (D/A) | 50 | 50 | |
| `stale-index-update` (a commit doesn't move a key's index entry) | C1, the read window | 97 | 51 | C2 19, R2 9, the quiet run 18 |
| `get-truncates` (Get drops a value's last byte) | C3 | 100 | 65 | after a clean reopen 28, the quiet run 7 |
| `scan-skips-first` (an iterator skips its first entry) | C2 | 36 | 36 | |
| `merge-copies-stale` (merge copies superseded records) | M1 via R2 and the quiet run | 97 | 28 R2 + 58 quiet run | C1 7, C2 4 |
| `reopen-skips-active-segment` (recovery skips the active segment) | R2 and the quiet run | 86 | 80 | C1 5, C2 1 |
| `no-dir-lock` (Open takes no directory lock) | E1 | 80 | 80 | |
| upstream's own recovery (`truncate-torn-tail` off) | R1 | 65 of 300 | 55 | the panic of finding 3: 7; D/A 3 (finding 8, before its fix) |

Every check failed on its plant. The recovery-prefix and read-window
checks (the two that matter most) caught their plants on 54 and 51
seeds. Plants that only some workloads can reach are caught on fewer
seeds: `scan-skips-first` needs iterators and readers in the same seed,
`index-without-batch-end` a crash inside a batch.

## 16. Baseline

With every candidate fix on (`knownFixes`: findings 1 to 8 and 11), 200
seeds each, 2026-11-27, go-dst-kit `8c1fe23`, all pass:
`TestDSTContractFixed` (no faults, final power loss),
`TestDSTCrashesFixed` (power-loss crashes and disk faults),
`TestDSTKillsFixed` (crashes and kills mixed). The default build, on
upstream's behaviour with the known bugs' paths avoided, passes too:
`TestDSTContract` and `TestDSTKills`, 200 seeds each. The dedicated
tests of findings 1 to 7 all fail upstream and pass with their fix.

Baseline failures met on the way, all classified: seeds 32, 37 (finding
6), 81, 124 (finding 7), 159 (finding 8), 78 (finding 5); 44 and 11 were
harness bugs (the model's BytesPerSync count didn't restart at Open, and
counted every write of a batch where rosedb writes one record per key),
fixed in the model; 5, 17, 21 were a deadlock in my first
`iterator-merge-safe`, fixed.

Disk errors (`Faults.DiskErrors`, 50 seeds, crashes and disk faults too,
every fix on): 3 of 50 failed, all rosedb bugs: seed 2 (finding 10,
fsyncgate), seed 3 (finding 9), seed 4 (finding 11, which
`merge-install-idempotent` then fixed; in a replay moved by logging the
same seed showed finding 10 instead). The harness, as the fault model
allows: Open retries on ENOSPC and EIO; reads, scans and merges may fail
with them; a failed append counts as not applied; a failed synced commit
stops writing for that incarnation; a failed DB.Sync advances nothing.
Elsewhere rosedb took the errors well: across the 50 seeds, 340 failed
reads, 75 failed writes, 43 failed fsyncs and 172 failed merges.

## 17. Blind benchmark: rosedb's and wal's issues and PRs

Read after the sweeps and reproductions, as agreed: all 143 rosedb
issues, 185 rosedb PRs, 21 wal issues and 30 wal PRs, open and closed
(titles all; bodies of the 25 about crashes, durability, merges,
corruption, concurrency and panics).

### Our findings against what's reported

| Finding | Reported? |
|---|---|
| 1 new segment's directory never fsynced | Yes, in part: wal#51 (open, 2026-11-07), its suggested fix 3 ("strict POSIX only") |
| 2 merge output never fsynced | Yes: rosedb#345 (open, 2026-10-22), and rosedb#350's last point |
| 3 torn tail: Open fails / panics | Yes: wal#51 (open), with the panic suspected for rosedb#315 (a panic of the same shape reported in 2024, closed as fixed in v2.3.8) |
| 4 iterators race with Merge(true) | No (new) |
| 5 Close racing a merge | No (new). Close's wait for a running merge came with PR #337 (merged, in our base); the race is in that wait |
| 6 BytesPerSync does nothing | No (new). rosedb#344 (closed, fixed by PR #346 in our base) was `Options.Sync = true` never syncing, from the same cause (wal PR #31 removed the sync from `WriteAll`); BytesPerSync wasn't covered |
| 7 unfinished merge's hint file installed | No (new). PR #342 (open) is about a different case, an install interrupted after replacing some segments |
| 8 finished merge removed non-atomically | No (new) |
| 9 failed Merge(true) leaves a broken index | No (new) |
| 10 fsyncgate: the WAL appends on after a failed fsync | No (new) |
| 11 interrupted install re-run deletes installed segments | Yes: rosedb#350 (open, 2026-11-22) first point, PR #348 (open); related PR #342 |

So: 4 already reported (1 partly, 2, 3, 11) and 7 new (4, 5, 6, 7, 8, 9,
10). Most reports that overlap ours are recent (October and November
2026). And the bug our `skip-commit-sync` plant re-creates (a synced
commit that skips its fsync) is rosedb#344, fixed before our base: the
plant shows our recovery-prefix check catches it on 54 of 100 seeds.

### Reported crash, durability and concurrency bugs we missed, and why

| Report | What | Why we missed it |
|---|---|---|
| rosedb#350, points 2 and 3 | a failed rename in `loadMergeFiles` is ignored (Windows file locks; the merge directory on another filesystem, EXDEV) | Outside the fault model: our disk never fails a rename, and the merge directory is always on the same filesystem |
| rosedb#351 | `defer batch.Rollback()` after Commit unlocks an unlocked mutex: a fatal error | The workload never calls Rollback after Commit, or Commit twice (API usage not exercised) |
| rosedb#349 | DeleteExpiredKeys loops forever holding the write lock | The workload uses no TTLs and never calls DeleteExpiredKeys (not exercised) |
| wal#51, last paragraph | a torn record spanning blocks (FIRST chunk without its LAST) reads as `io.EOF`, so repair doesn't truncate it | Exercised (large values span blocks) but not found: our `truncate-torn-tail` has the same gap; a tear must land between a FIRST and LAST chunk of the last write, which the seeds we ran didn't hit or which the check didn't tell from a clean end. Checks too weak here |
| wal PR #45 (closed) | data races on the active segment's fields under concurrent reads and writes | Out of the method: the simulation runs one goroutine at a time, so it can't see data races; that needs `-race` on real runs |
| rosedb#315 (closed) | invalid crc on reads after minutes of use, with large keys | Likely the same race (wal PR #45) or the panic of finding 3; not reproducible from the report |
| rosedb#316 (closed) | all data lost after the IDE killed the process | Too little to compare; our kill sweeps keep every acknowledged write with the fixes on |

## 18. How to run

The simulation runs from this branch with `go.work` listing `.`,
`../wal` (branch `dst`) and go-dst-kit, or with the versions go.mod pins.
Use `GOMAXPROCS=4` or so on a shared machine: sweeps are CPU-bound and
slow each other down a lot.

```
go test -run 'TestDST' .                   # default build: upstream behaviour, sweeps that avoid the known bugs
go test -tags dstbugs -run 'TestDST' .     # every fix on: full sweeps, one test per finding, the planted bugs
go test -tags dstbugs -run '^TestDSTCrashesFixed$' -dst.seed=159 -dst.v .   # replay a seed with its event log
DST_LOGDIR=1 go test ... -dst.seed=N -dst.v   # also list the data and merge directories at each restart
DSTFIX=merge-sync DSTBUG=no-sync-on-rotate go test -tags dstbugs ...      # choose fixes and planted bugs by hand
go test -tags dstbugs -run 'TestDSTChecksCatchBugs' -timeout 0 .          # every check against its planted bug (about 15 minutes)
```

Flags: `-dst.seeds=N` (default 200), `-dst.seed=N` (one seed),
`-dst.keepgoing` (report every failing seed), `-dst.v` (event log).
After changing the migration (`.dstmigrate/manual.py`), rerun
`.dstmigrate/run.sh`: it regenerates rosedb's files from `ebb22b6`.

The upstream reproductions are plain `go test -run <test> .` on their
branches (section 14).

