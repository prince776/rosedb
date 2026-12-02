//go:build dstbugs

package rosedb

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"
	"github.com/prince776/go-dst-kit/faults"
)

// plant is a re-inserted bug and the check meant to catch it.
type plant struct {
	bug    string    // $DSTBUG
	faults fault.Mix // the sweep it runs in
	sc     scenario
	check  string // a regexp the failure must match: the check that must catch it
	why    string
	// without, if set, is a known fix left off: the bug is upstream's own
	// (bug is then empty).
	without string
	seeds   int // default 100
}

var plants = []plant{
	{"skip-commit-sync", crashes, scenario{}, "^D/A after a crash",
		"D1: a Sync=true commit skips its fsync; a crash loses acknowledged synced writes", "", 0},
	{"index-without-batch-end", crashes, scenario{}, "^D/A after a crash",
		"A1: recovery applies a batch's records without its end record; a torn batch recovers in part (no prefix)", "", 0},
	// An unsynced rolled segment surfaces as lost writes (D/A) or, torn, as
	// damage in an older segment, which Open rightly refuses (R1), or as
	// an index pointing at what's gone.
	{"no-sync-on-rotate", crashes, scenario{}, "^(D/A after a crash|R1:|after Open:)",
		"D3: a rolled segment isn't synced, but DB.Sync syncs only the active one", "", 0},
	{"buffer-until-sync", kills, scenario{}, "^D/A after a kill",
		"D2: the WAL keeps appends in memory until Sync; a kill loses acknowledged writes", "", 0},
	{"db-sync-noop", fault.Mix{}, scenario{finalPowerLoss: true}, "^D/A after a crash",
		"the power-loss final: DB.Sync does nothing; only the final power loss can catch it (the boot check after it reports the loss)", "", 0},
	{"stale-index-update", fault.Mix{}, scenario{}, "^C1:",
		"C1: a commit doesn't move an existing key's index entry; reads return the old value", "", 0},
	{"get-truncates", fault.Mix{}, scenario{}, "^C1/C3:",
		"C3: Get drops a value's last byte", "", 0},
	{"scan-skips-first", fault.Mix{}, scenario{}, "^C2:",
		"C2: an iterator skips its first entry", "", 0},
	{"merge-copies-stale", fault.Mix{}, scenario{}, "^(R2: a clean close and reopen|quiet run)",
		"M1: merge copies superseded records; deleted or overwritten values come back", "", 0},
	{"reopen-skips-active-segment", fault.Mix{}, scenario{}, "^(R2: a clean close and reopen|quiet run)",
		"R2 and the quiet run: recovery doesn't replay the active segment; a reopen loses writes", "", 0},
	{"no-dir-lock", fault.Mix{}, scenario{}, "^E1:",
		"E1: Open takes no directory lock; a second instance opens the same directory", "", 0},
	{"", crashes, scenario{}, "^R1: Open failed",
		"R1: upstream's own recovery, which fails on a torn tail (finding 3)", "truncate-torn-tail", 300},
}

var (
	crashes = fault.Enable("host.power-loss", "points.latency").Enable(faults.Disk()...)
	kills   = fault.Enable("process.kill", "points.latency")
)

// Verifies: every check of the contract test catches the bug meant for it.
// Fails if: a planted bug passes its sweep, or is caught only by some other
// check (each failure's message names the check). The known fixes are on,
// so the sweeps fail only for the planted bug: TestDSTContractFixed and
// TestDSTCrashesFixed are the same sweeps passing without one.
func TestDSTChecksCatchBugs(t *testing.T) {
	t.Setenv("DSTFIX", knownFixes)
	for _, p := range plants {
		name := p.bug
		if p.without != "" {
			name = "without-" + p.without
		}
		sweep := "no faults"
		switch {
		case (p.faults.Enables("host.power-loss") || p.faults.Enables("host.crash")):
			sweep = "crashes"
		case (p.faults.Enables("process.kill") || p.faults.Enables("host.crash")):
			sweep = "kills"
		}
		t.Run(name+"/"+sweep, func(t *testing.T) {
			t.Setenv("DSTBUG", p.bug)
			if p.without != "" {
				t.Setenv("DSTFIX", strings.ReplaceAll(knownFixes, p.without, ""))
			}
			o := contractOpts(p.faults)
			o.Seeds, o.KeepGoing, o.DeterminismChecks = 100, true, -1
			if p.seeds > 0 {
				o.Seeds = p.seeds
			}
			rep := dsttest.Sweep(t, o, func(h *dsttest.Harness) { contract(h, p.sc) })
			byCheck := 0
			re := regexp.MustCompile(p.check)
			labels := map[string]int{} // every failure, by the check that made it
			example := map[string]string{}
			for _, f := range rep.Failed {
				msg := f.Err.Error()
				if re.MatchString(msg) {
					byCheck++
				}
				label := checkLabel(msg)
				if labels[label]++; labels[label] == 1 {
					example[label] = fmt.Sprintf("seed %d: %s", f.Seed, firstLine(msg))
				}
			}
			for _, l := range slices.Sorted(maps.Keys(labels)) {
				t.Logf("  %3d by %s (e.g. %s)", labels[l], l, example[l])
			}
			switch {
			case len(rep.Failed) == 0:
				t.Errorf("%s: missed in %d seeds (%s)", name, rep.Runs, p.why)
			case byCheck == 0:
				t.Errorf("%s: %d of %d seeds failed, none by %q; first: %v", name, len(rep.Failed), rep.Runs, p.check, rep.Failed[0].Err)
			default:
				t.Logf("%s: caught on %d of %d seeds, %d by %q; first: %v", name, len(rep.Failed), rep.Runs, byCheck, p.check, firstLine(rep.Failed[0].Err.Error()))
			}
		})
	}
}

// checkLabel is the check a failure message names: the text before its
// first colon (as "D/A after a crash", "C1", `final check "..." failed`).
func checkLabel(msg string) string {
	if i := strings.Index(msg, ": "); i >= 0 {
		msg = msg[:i]
	}
	return msg[:min(len(msg), 100)]
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	return s[:min(len(s), 240)]
}
