package rosedb

import (
	"testing"

	"github.com/prince776/go-dst-kit/dsttest"
)

// TestDSTContract: the contract with scheduling only: no faults, and no
// final power loss (findings 1 and 2 break that; TestDSTContractFixed in
// the dstbugs build runs it with their candidate fixes).
func TestDSTContract(t *testing.T) {
	dsttest.Run(t, contractOpts(dsttest.Faults{}), func(h *dsttest.Harness) { contract(h, scenario{}) })
}
