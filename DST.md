# Deterministic simulation testing of rosedb

This fork (`prince776/rosedb`, branch `dst`, with `prince776/wal` branch
`dst` for its WAL) is meant to run rosedb under
[go-dst-kit](https://github.com/prince776/go-dst-kit): every goroutine,
lock, timer, clock read, random draw and file operation goes through a
`*dst.World`, real in production and simulated in tests, so a run is
decided by its seed and any failure replays exactly.

Status as of 2026-11-27: design approved (checkpoint 1); **phase 1 item 1
done** (the migration, upstream tests on the real World, a no-fault smoke
sweep: checkpoint 2). Next: item 2, the contract workload and checks. Base commits: rosedb `ebb22b6` (upstream
main), wal `v1.3.8` (`d2a45e0`; what rosedb's go.mod pins; wal main has 2
later commits, not read).

Blind benchmark rule: rosedb's open GitHub issues and recent PRs are not
read until the sweeps exist (checkpoint 4). Only commit titles that `git
log` printed while cloning have been seen.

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

### Candidate fixes so far

All behind `DSTFIX` in the dstbugs build (`knownFixes` in
`dst_bugs_test.go`); the default build is upstream's behaviour.

| Fix | Where | What |
|---|---|---|
| `segment-dir-sync` | wal `openSegmentFile` | fsync the directory when a segment is created |
| `merge-sync` | rosedb `doMerge`, `loadMergeFiles` | sync the merge output and marker before it counts as finished; sync the data directory after installing it |
| `truncate-torn-tail` | wal `readInternal`, rosedb `loadIndexFromWAL` | a chunk past the end of the file is a CRC error; in the active segment, recovery truncates there |

### Test layout (Prince's convention from raft)

- Default build: `TestDSTSmoke`, `TestDSTContract` (no faults, no final
  power loss: findings 1 and 2 break that). Green.
- dstbugs build: one dedicated test per finding, failing on upstream and
  passing with its fix (`TestNewSegmentDirSync`, `TestMergeOutputDurable`,
  `TestTornTailOpens`); the full sweeps with every known fix on
  (`TestDSTContractFixed`, `TestDSTCrashesFixed`); and
  `TestDSTChecksCatchBugs`, each check against the bug planted for it.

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
