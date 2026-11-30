package rosedb

import (
	"testing"

	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"
)

// The default build's sweeps avoid the paths known bugs break (DST.md
// section 12): no final power loss (findings 1 and 2), no power-loss
// crashes (1 to 3), no iterators beside merges (4), no Close racing a
// merge (5). The dstbugs build
// runs the full sweeps with every known fix on (dst_bugs_test.go).

// defaultOpts pins off the iterators (finding 4) and a Close racing a
// merge (finding 5).
func defaultOpts(f fault.Mix) dsttest.Options {
	o := contractOpts(f)
	o.Features = map[string]bool{featIterators: false, featCloseRace: false}
	return o
}

// TestDSTContract: the contract with scheduling only, no faults.
func TestDSTContract(t *testing.T) {
	dsttest.Run(t, defaultOpts(fault.Mix{}), func(h *dsttest.Harness) { contract(h, scenario{}) })
}

// TestDSTKills: process kills (the host stays up, so the disk keeps what
// was written): every acknowledged write must survive (D2).
func TestDSTKills(t *testing.T) {
	dsttest.Run(t, defaultOpts(fault.Enable("process.kill", "points.latency")), func(h *dsttest.Harness) {
		contract(h, scenario{}, "restarted after a kill")
	})
}
