//go:build dstbugs

package rosedb

import (
	"os"
	"slices"
	"strings"
)

// bug reports whether the known bug name is re-inserted: named in
// $DSTBUG (comma-separated). fix reports whether the candidate fix name
// is on: named in $DSTFIX. Both read the environment on each call, so a
// test can set it (t.Setenv) before a sweep.
func bug(name string) bool { return slices.Contains(strings.Split(os.Getenv("DSTBUG"), ","), name) }

func fix(name string) bool { return slices.Contains(strings.Split(os.Getenv("DSTFIX"), ","), name) }
