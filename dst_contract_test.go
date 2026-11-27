package rosedb

import (
	"testing"

	"github.com/prince776/go-dst-kit/dsttest"
)

// TestDSTContract: the contract with scheduling only, no faults.
func TestDSTContract(t *testing.T) {
	dsttest.Run(t, contractOpts(dsttest.Faults{}), func(h *dsttest.Harness) { contract(h) })
}

// TestDSTCrashes: power-loss crashes (unsynced data lost, the first lost
// write of a file torn), power loss inside I/O calls, harsh or ordered
// write-back.
func TestDSTCrashes(t *testing.T) {
	dsttest.Run(t, contractOpts(dsttest.Faults{Crash: true, Disk: true}), func(h *dsttest.Harness) {
		contract(h, "restarted after a crash")
	})
}
