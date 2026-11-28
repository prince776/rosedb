//go:build dstbugs

package rosedb

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dsttest"
)

// The guided-exploration testbed (go-dst-kit PLAN.md E): one combined
// sweep drawing every scenario and fault per seed (merges with and
// without reopen, clean reopens, a Close racing a merge, iterators,
// large batches; crashes, kills, power loss inside I/O, torn tails,
// disk errors), short runs, the known fixes on. The hard planted bugs
// (guidedPlants) each need a chain of rare events in one run.

// guidedFaults is every fault class rosedb's machine can meet.
// DiskErrors stays out: the contract harness doesn't pass with them yet
// (TestDSTDiskErrors fails on the dst branch too: Close leaves the
// directory lock after a failed close, reads fail with EIO after a
// reopen), so they'd mask the plants.
var guidedFaults = dsttest.Faults{Crash: true, Kill: true, Disk: true}

// guidedFixes are the known fixes and the testbed's own finding (a
// merge drops records superseded by writes not yet durable:
// TestScriptedMergeSupersededUnsynced).
const guidedFixes = knownFixes + ",merge-syncs-newer-writes"

func guidedOpts(seeds int) dsttest.Options {
	return dsttest.Options{Seeds: seeds, Faults: guidedFaults, FaultPhase: time.Second, RecoveryPhase: 600 * time.Millisecond, KeepGoing: true, DeterminismChecks: -1}
}

// guided is the combined sweep with the probe (markers, abstract state,
// progress); plain is the same without it. The probe doesn't change a
// run (it uses no World), only costs: plain sweeps leave it out.
func guided(h *dsttest.Harness) { contract(h, scenario{finalPowerLoss: true, guided: true}) }
func plain(h *dsttest.Harness)  { contract(h, scenario{finalPowerLoss: true}) }

// TestDSTGuidedBaseline: the combined sweep with no plant passes.
func TestDSTGuidedBaseline(t *testing.T) {
	t.Setenv("DSTFIX", guidedFixes)
	t.Setenv("DSTBUG", "")
	dsttest.Run(t, guidedOpts(200), guided)
}

// guidedPlants are the hard planted bugs, each needing a chain of rare
// events in one run.
var guidedPlants = []string{
	"install-last-not-idempotent",  // a merge finished, its install (at Open or in Merge(true)) cut by a power loss after the last segment moved, then Open
	"rotate-sync-deferred",         // a batch rolls the segment, a synced commit or DB.Sync within 2ms, a power loss before the deferred fsync
	"merged-next-segment-skipped",  // a merge finished but not installed, the segment after it rolled, then an Open installs it
	"torn-first-chunk-kept",        // a merge installed, the first write into its new segment torn by a power loss, then Open
	"merge-hint-unsynced-multiseg", // a merge whose output fills three segments, a power loss before the hint is written back
}

// failureKind is a failure's check: its message up to the first colon.
func failureKind(err error) string {
	s := err.Error()
	if i := strings.Index(s, ":"); i > 0 && i < 70 {
		return s[:i]
	}
	return s[:min(len(s), 70)]
}

// TestDSTGuidedRates measures a plain sweep per plant: GUIDED_PLANT
// (default all), GUIDED_SEEDS (300), GUIDED_FIRST (1).
func TestDSTGuidedRates(t *testing.T) {
	if os.Getenv("GUIDED_RATES") == "" {
		t.Skip("GUIDED_RATES=1 to measure")
	}
	seeds, first := 300, uint64(1)
	if n, err := strconv.Atoi(os.Getenv("GUIDED_SEEDS")); err == nil {
		seeds = n
	}
	if n, err := strconv.ParseUint(os.Getenv("GUIDED_FIRST"), 10, 64); err == nil {
		first = n
	}
	plants := guidedPlants
	if p := os.Getenv("GUIDED_PLANT"); p != "" {
		plants = strings.Split(p, ",")
	}
	t.Setenv("DSTFIX", guidedFixes)
	for _, p := range plants {
		t.Setenv("DSTBUG", p)
		o := guidedOpts(seeds)
		o.FirstSeed = first
		start := time.Now()
		rep := dsttest.Sweep(o, plain)
		kinds := map[string]int{}
		firstAt := uint64(0)
		for _, r := range rep.Failed {
			kinds[failureKind(r.Err)]++
			if firstAt == 0 || r.Seed < firstAt {
				firstAt = r.Seed
			}
		}
		var ks []string
		for k, n := range kinds {
			ks = append(ks, fmt.Sprintf("%s=%d", k, n))
		}
		sort.Strings(ks)
		t.Logf("%s: %d of %d failed (first seed %d) in %v: %s", p, len(rep.Failed), rep.Runs, firstAt, time.Since(start).Round(time.Second), strings.Join(ks, "; "))
	}
}

// TestDSTGuidedCompare: runs to a plant's first failure, plain sweep
// against guided exploration (dsttest.Explore), within a budget.
// GUIDED_ARM=plain|guided, GUIDED_PLANT (one), GUIDED_FIRST (1),
// GUIDED_BUDGET (2000), GUIDED_BY (ExploreBy; default every signal but
// interleaving pairs, which cost a stack walk per step).
func TestDSTGuidedCompare(t *testing.T) {
	arm, plant := os.Getenv("GUIDED_ARM"), os.Getenv("GUIDED_PLANT")
	if arm == "" || plant == "" {
		t.Skip("GUIDED_ARM and GUIDED_PLANT to measure")
	}
	budget, first := 2000, uint64(1)
	if n, err := strconv.Atoi(os.Getenv("GUIDED_BUDGET")); err == nil {
		budget = n
	}
	if n, err := strconv.ParseUint(os.Getenv("GUIDED_FIRST"), 10, 64); err == nil {
		first = n
	}
	t.Setenv("DSTFIX", guidedFixes)
	t.Setenv("DSTBUG", plant)
	o := guidedOpts(budget)
	o.FirstSeed = first
	start := time.Now()
	var rep dsttest.Report
	firstAt := -1  // runs up to and including the first failure
	firstVia := "" // the feature the first failing run was forked for ("": a fresh seed)
	switch arm {
	case "plain":
		o.KeepGoing = false // the runs before the first failure all run
		rep = dsttest.Sweep(o, plain)
		for _, r := range rep.Failed {
			if n := int(r.Seed-first) + 1; firstAt < 0 || n < firstAt {
				firstAt = n
			}
		}
	case "guided":
		o.Explore = budget
		o.ExploreBy = "markers,order,states,progress"
		if by := os.Getenv("GUIDED_BY"); by != "" {
			o.ExploreBy = by
		}
		rep = dsttest.Explore(o, guided)
		for i, r := range rep.Results {
			if r.Err != nil && firstAt < 0 {
				firstAt, firstVia = i+1, r.Via
			}
		}
	default:
		t.Fatalf("GUIDED_ARM %q", arm)
	}
	kinds, roots, via := map[string]int{}, map[uint64]bool{}, map[string]int{}
	for _, r := range rep.Failed {
		kinds[failureKind(r.Err)]++
		roots[r.Seed] = true
		v := r.Via
		if v == "" {
			v = "fresh"
		}
		via[v]++
	}
	var vs []string
	for v, n := range via {
		vs = append(vs, fmt.Sprintf("%s=%d", v, n))
	}
	sort.Strings(vs)
	var ks []string
	for k, n := range kinds {
		ks = append(ks, fmt.Sprintf("%s=%d", k, n))
	}
	sort.Strings(ks)
	el := time.Since(start)
	ran := rep.Runs
	t.Logf("RESULT plant=%s arm=%s first=%d budget=%d: first failure at run %d (via %q); %d failing runs from %d roots; %d runs in %v (%v/run); %d states; kinds: %s; via: %s",
		plant, arm, first, budget, firstAt, firstVia, len(rep.Failed), len(roots), ran, el.Round(time.Second), (el / time.Duration(max(ran, 1))).Round(time.Millisecond), rep.States, strings.Join(ks, "; "), strings.Join(vs, "; "))
}
