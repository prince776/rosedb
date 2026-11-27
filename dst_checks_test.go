//go:build dstbugs

package rosedb

import (
	"strings"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dsttest"
)

// plant is a re-inserted bug and the check meant to catch it.
type plant struct {
	bug    string         // $DSTBUG
	faults dsttest.Faults // the sweep it runs in
	sc     scenario
	check  string // the failure's prefix: the check that must catch it
	why    string
	// without, if set, is a known fix left off: the bug is upstream's own
	// (bug is then empty).
	without string
	seeds   int // default 100
}

var plants = []plant{
	{"skip-commit-sync", dsttest.Faults{Crash: true, Disk: true}, scenario{}, "D/A after a crash",
		"D1: a Sync=true commit skips its fsync; a crash loses acknowledged synced writes", "", 0},
	{"index-without-batch-end", dsttest.Faults{Crash: true, Disk: true}, scenario{}, "D/A after a crash",
		"A1: recovery applies a batch's records without its end record; a torn batch recovers in part (no prefix)", "", 0},
	{"no-sync-on-rotate", dsttest.Faults{Crash: true, Disk: true}, scenario{}, "D/A after a crash",
		"D3: a rolled segment isn't synced, but DB.Sync syncs only the active one", "", 0},
	{"skip-commit-sync", dsttest.Faults{}, scenario{finalPowerLoss: true}, "D/A after a crash",
		"the power-loss final: with no other fault, only the final power loss can catch it", "", 0},
	{"stale-index-update", dsttest.Faults{}, scenario{}, "C1:",
		"C1: a commit doesn't move an existing key's index entry; reads return the old value", "", 0},
	{"get-truncates", dsttest.Faults{}, scenario{}, "C1/C3:",
		"C3: Get drops a value's last byte", "", 0},
	{"scan-skips-first", dsttest.Faults{}, scenario{}, "C2:",
		"C2: an iterator skips its first entry", "", 0},
	{"merge-copies-stale", dsttest.Faults{}, scenario{}, "",
		"M1: merge copies superseded records; deleted or overwritten values come back", "", 0},
	{"reopen-skips-active-segment", dsttest.Faults{}, scenario{}, "",
		"R2 and the quiet run: recovery doesn't replay the active segment; a clean reopen loses writes", "", 0},
	{"", dsttest.Faults{Crash: true, Disk: true}, scenario{}, "R1: Open failed",
		"R1: upstream's own recovery, which fails on a torn tail (finding 3)", "truncate-torn-tail", 300},
}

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
		t.Run(name+"/"+map[bool]string{true: "crashes", false: "no faults"}[p.faults.Crash], func(t *testing.T) {
			t.Setenv("DSTBUG", p.bug)
			if p.without != "" {
				t.Setenv("DSTFIX", strings.ReplaceAll(knownFixes, p.without, ""))
			}
			o := contractOpts(p.faults)
			o.Seeds, o.KeepGoing, o.DeterminismChecks = 100, true, -1
			if p.seeds > 0 {
				o.Seeds = p.seeds
			}
			rep := dsttest.Sweep(o, func(h *dsttest.Harness) { contract(h, p.sc) })
			byCheck := 0
			for _, f := range rep.Failed {
				if strings.Contains(f.Err.Error(), p.check) {
					byCheck++
				}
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

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	return s[:min(len(s), 240)]
}

var _ = time.Second
