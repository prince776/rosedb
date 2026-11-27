//go:build !dstbugs

package rosedb

// bug reports whether a known bug is re-inserted, and fix whether a
// candidate fix is on, for the deterministic simulation tests (DST.md).
// Only a build with the dstbugs tag can turn either on: here both are
// always false.
func bug(name string) bool { return false }

func fix(name string) bool { return false }
