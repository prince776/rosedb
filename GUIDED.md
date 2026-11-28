# Guided exploration on rosedb

The second testbed for go-dst-kit's guided exploration (`dsttest.Explore`,
go-dst-kit PLAN.md section E), after hashicorp/raft. It asks one question:
does forking runs that reached something rare find bugs in fewer runs than
plain seeds? This file says how the testbed is built, how to rerun each
table below, which commits each rests on, and the false positives caught on
the way.

Branches (prince776 forks): rosedb `guided` (from `dst`, DST.md there
describes the adoption), wal `guided` (one planted bug). Everything here
is in the `dstbugs` build.

## Setup

```
git -C ~/projects/rosedb worktree add ../rosedb-guided guided
git -C ~/projects/wal worktree add ../wal-guided guided
# go.work in rosedb-guided (git-excluded):
go 1.25.0
use (
	.
	../wal-guided
	../go-dst-kit-hardening   # or any go-dst-kit checkout at the commit a table names
)
```

`GOTOOLCHAIN=go1.25.0`, `GOMAXPROCS=4`. rosedb's go.mod still pins the
adoption's wal; the testbed needs go.work for `rotate-sync-deferred`.

## The combined sweep

`dst_guided_test.go`: the adoption's `contract` workload (one writer,
readers, a background merger with and without reopen, clean reopens, a
Close racing a merge, iterators, large batches: each a swarm feature, on
in half the seeds), with `Faults{Crash, Kill, Disk}` (power loss, process
kills, torn and lost writes, holes, power loss inside I/O, unordered
directory changes, all drawn per seed), 1s of faults and 0.6s of recovery,
a final power loss after the quiet run. Every known fix is on
(`guidedFixes`: the adoption's nine, and 12-14 below). Disk errors stay
out: the contract harness doesn't pass with them on `dst` either (DST.md
16 counts only the three failures the runner prints).

`TestDSTGuidedBaseline` must pass (1000 of 1000 seeds on go-dst-kit
f3cc891 with rosedb guided 1bd02fd; 300 of 300 on 4ed2672 with 94f17ff). A plain run costs 60-140ms of wall time at GOMAXPROCS=4.

## Planted bugs

Each is a chain of runtime events in one run (raft showed that bugs
decided by a seed's configuration don't gain from forking), behind its own
`DSTBUG` switch, and each has a scripted case
(`dst_guided_scripted_test.go`) that plays the chain on purpose, passes
without the plant and fails with it (the power-loss ones over 30 seeds,
since what a crash keeps is the seed's).

| Plant | Where | The chain | Check that catches it |
|---|---|---|---|
| `install-last-not-idempotent` | merge.go | a merge finished, its install (at Open or in Merge(true)) cut by a power loss after the last segment moved, Open again: the last merged segment is deleted | after Open / D/A |
| `rotate-sync-deferred` | wal.go | a batch rolls the segment, the old segment's fsync deferred 300us; a synced commit or DB.Sync in that window, then a power loss | D/A, R1 |
| `merged-next-segment-skipped` | db.go | a merge finished but not installed, two more segments rolled, an Open installs it and skips the first segment after the merged ones | R2, D/A |
| `torn-first-chunk-kept` | db.go | a merge installed, the first write into the segment it rotated to torn by a power loss: Open fails instead of truncating | R1 |
| `merge-hint-unsynced-multiseg` | merge.go | a merge whose output fills three segments skips the hint file's sync, then a power loss | D/A, R1 |

`setPlant` also takes `unfix:<switch>`: a real bug with its fix off
(finding 12 is `unfix:merge-syncs-newer-writes`).

## The probe (what guidance sees)

`dst_probe_test.go`, chosen from how rosedb works, not from the plants. It
uses no World, so a run is the same with it or without it (plain arms leave
it out: it costs about 1.5x).

- Markers: rosedb reports its situations through an unexported
  `Options.mark` hook (nil outside the harness): merge rotated the active
  segment / output written / output spans segments / finished; install
  started / moved a segment / resumed an interrupted install / done / at
  Open / discarded an unfinished merge; recovery truncated a torn tail /
  stopped at corruption; write rolled the segment; error paths (a
  commit's write or sync failed). Plus the harness's own markers and the
  runner's fault and crash-outcome markers ("fault: a machine crashed",
  "a crash lost an unsynced write", ...).
- Abstract state (since 94f17ff): the merge's phase (none, rotated, output
  written, finished and awaiting install, installing), whether the active
  segment holds unsynced acknowledged writes, segments since the last
  merge (capped at 4), acknowledged writes a power loss may take
  (bucketed 0, 1-3, 4-15, 16+), restarts (capped at 4). The first version
  (merge phase x segments since merge x unsynced bucket: 100 values)
  saturated: every guided cell reached all 100. The finer one reaches
  190-680 per cell.
- Progress: acknowledged writes a power loss may take; segments since the
  last finished merge.

## Commands

```
# plain rates: GUIDED_PLANT (comma list; default every plant), GUIDED_SEEDS, GUIDED_FIRST
GUIDED_RATES=1 GUIDED_SEEDS=4000 GUIDED_PLANT=torn-first-chunk-kept \
  go test -timeout 0 -tags dstbugs -run '^TestDSTGuidedRates$' -v .

# one cell: runs to the first failure (both arms stop there)
GUIDED_ARM=plain|guided GUIDED_PLANT=<plant> GUIDED_FIRST=<seed> GUIDED_BUDGET=2000 \
  [GUIDED_BY=markers,states,progress] [GUIDED_STRIKE=0.5] [GUIDED_FRESH=0.5] [GUIDED_KEEPGOING=1] \
  go test -timeout 0 -tags dstbugs -run '^TestDSTGuidedCompare$' -v .
```

The RESULT line gives the run of the first failure, its `Via` (the feature
the run was forked for; "" for a fresh seed), the failing paths, cost per
run and states reached. A guided cell's fresh runs are its first seeds in
order, so when guided's first find is a fresh seed s, plain from the same
first seed fails at run s - first + 1.

Checking a find (every one in the tables was checked): replay its path
with no plant, which must pass, and fresh finds with the plant too, which
must fail:

```
go test -tags dstbugs -run '^TestDSTGuidedBaseline$' -v . -args '-dst.path=<path>'
GUIDED_ARM=plain GUIDED_PLANT=<plant> GUIDED_FIRST=<seed> GUIDED_BUDGET=1 go test ... -run '^TestDSTGuidedCompare$'
```

## Results

Runs to the first failure; guided budget 2000, plain up to 4000. Default
guided options: ExploreBy markers,states,progress; ExploreStrike 0.5;
ExploreFresh 0.5.

### The rarest plants (the result)

go-dst-kit 4ed2672; rosedb guided 440be22 for torn and hint, ffe1c29 (the
D4 fix) for install. torn's and hint's finds were rechecked on ffe1c29.

| Plant (plain, 4000 seeds from 1) | First seed | Guided (via) | Plain |
|---|---|---|---|
| install (2) | 1 | none | 1718 |
| | 4001 | 737 (fresh) | 388 |
| | 8001 | none | none |
| | 12001 | 1354 (state, strike) | 2466 |
| torn (3) | 1 | 125 (state, strike) | 2108 |
| | 4001 | 32 (fresh) | 32 |
| | 8001 | none | 1486 |
| | 12001 | 335 (fresh) | 187 |
| hint (0) | 1 | 1586 (progress, strike) | none |
| | 4001 | none | none |
| | 8001 | 725 (progress, strike) | 2576 |
| | 12001 | 99 (fresh) | 66 |

Guided found 8 of 12 within 2000 runs, plain 6. Every fork find was a
strike fork (a fault injected just after the fork); they are guided's wins
(1.8x to 17x). Fresh finds come 1.5-1.9x later than plain's: half the
budget goes to forks.

### Re-validation on go-dst-kit abface0

go-dst-kit main abface0 (relative stalls, error latency, the I/O
power-loss restart, OpenFiles, DiskStalls since 4ed2672), rosedb guided
953f0ff, defaults (strike 0.5, fresh 0.5). Controls, no plant: plain 0
of 1000 seeds, guided 0 of 1000 runs. The four cells forks had won:

| Cell | 4ed2672 | abface0 (via) | Plain |
|---|---|---|---|
| install from 12001 | 1354 | 1656 (state, strike) | 2466 |
| torn from 1 | 125 | 439 (states, strike chain) | 2108 |
| hint from 1 | 1586 | 950 (marker "error: a commit's write failed") | none in 4000 |
| hint from 8001 | 725 | 283 (progress "segments since the last merge", strike) | 2576 |

Every find's path passes with no plant. The runs moved (the library
changes alter schedules); guided still wins all four.

### Fresh share 0.75

go-dst-kit abface0, rosedb guided 096586c, `GUIDED_FRESH=0.75`.

| Plant | First seed | Fresh 0.5 | Fresh 0.75 (via) | Plain |
|---|---|---|---|---|
| install | 1 | none | 1276 (state, strike) | 1718 |
| | 4001 | 737 | 516 (fresh) | 388 |
| | 8001 | none | 1013 (marker "merge found the database closed", strike) | none |
| | 12001 | 1354 | none | 2466 |
| torn | 1 | 125 | 1195 (state, strike) | 2108 |
| | 4001 | 32 | 32 | 32 |
| | 8001 | none | 575 (state, strike) | 1486 |
| | 12001 | 335 | 246 (fresh) | 187 |
| hint | 1 | 1586 | none | none |
| | 4001 | none | none | none |
| | 8001 | 725 | 293 (state) | 2576 |
| | 12001 | 99 | 82 (fresh) | 66 |

Against plain: 0.75 wins 5, loses 3 (1.24-1.33x, all fresh finds), 4
ties or no result; 0.5 won 4 and lost 5. Finds within 2000: 9 of 12, 8,
plain 6. Single runs per cell: the variance is large.

### Strike share 0.9 (not better)

go-dst-kit 4ed2672, rosedb guided at 440be22 plus `GUIDED_STRIKE` (in
ffe1c29), the cells a fork had found: torn from 1, 1364 (0.5: 125); hint
from 8001, 732 (725); install from 12001 and hint from 1 were D4 false
positives (below) and don't count. A higher share starved a fault-free
fork (install's at 12001 needs no strike).

### Plants plain finds at 1 in 167 to 1 in 333 (a tie)

go-dst-kit f3cc891 plus a8f7398, rosedb guided 6eb45d8, the old D4 model
(both arms alike), ExploreBy markers,states,progress, 1000 guided runs
with the full budget (no stop at the first failure).

| Target (plain per 1000) | First seed | Plain | Guided (via) |
|---|---|---|---|
| rotate-sync-deferred (6) | 1 | 90 | 150 (fresh) |
| | 1001 | 1226 | 117 (state) |
| merged-next-segment-skipped (3) | 1 | 187 | 352 (fresh) |
| | 1001 | 74 | 114 (fresh) |
| unfix:merge-syncs-newer-writes (4) | 1 | 352 | 676 (fresh) |
| | 1001 | 3 | 3 (fresh) |

Geometric mean of runs to the first failure: guided 106, plain 108.

## False positives caught

Each would have counted as a find; each was caught by a control or a
replay.

1. A strike fork after the fault phase ended the recovery phase at the
   fork (go-dst-kit, fixed in a8f7398): guided with no plant failed 6 of
   1000 runs, all strike forks, "the quiet run never finished". Earlier
   guided cells (before a8f7398) showed 2-4x more failing roots than plain
   and were mostly this.
2. A goroutine its machine's crash ended counted as unfinished workload
   (go-dst-kit, fixed in 4b10a00), met in a scripted case.
3. The model's D4 (BytesPerSync) count was not conservative (rosedb
   harness, fixed in ffe1c29, `TestModelBytesPerSyncWindow`): it counted
   from its own last durable point, rosedb from its own last sync, so the
   model could claim ops durable that rosedb never synced. Made
   install's plain finds at seeds 831, 11935, 12881 and a strike-0.9 find
   (path 99/...) false. Rule now: if the model's bytes over ops a..i since
   Open reach BytesPerSync, op a is durable, op i need not be. DST.md 12.6
   on `dst` notes the re-check (the finding stands).

Always run the no-plant control (`GUIDED_PLANT=no-such-plant`) after any
change to the explorer or the harness.

## Real bugs the combined sweep found (no plant)

With fix switches, in `guidedFixes`; each has a scripted case failing on
some seeds without its fix and none with it.

- Finding 12, `merge-syncs-newer-writes`: a merge leaves out records a
  write during the merge superseded, and the install removes the
  originals; if that write is unsynced, a power loss after the install
  loses both versions (seed 71). `TestScriptedMergeSupersededUnsynced`.
- Finding 13, `data-dir-synced`: Open creates the data directory and never
  syncs its parent; with unordered directory changes a power loss takes
  the whole database. `TestScriptedDataDirSynced`.
- Finding 14, `merge-install-ordered`: the install renames segments, hint
  and MERGEFIN and syncs only at the end; a power loss can keep MERGEFIN's
  rename and drop the others (seed 352). `TestScriptedMergeInstallOrdered`.
