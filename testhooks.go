package rosedb

// Test hooks: nil except in tests, which use them to hold a goroutine at
// a point where a race with another one matters.
var (
	// testHookCloseBeforeLock runs in Close after it has waited for any
	// running merge, before it takes db.mu.
	testHookCloseBeforeLock func()
	// testHookMergeUnlocked runs in a merge after it has rotated the log
	// and released db.mu, before it reads the segments to merge.
	testHookMergeUnlocked func()
)
