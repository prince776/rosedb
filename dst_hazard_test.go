package rosedb

import (
	"errors"
	"os"
	"testing"
)

// TestKeyBufferAliasing documents an API hazard (DST.md section 13), not a
// contract violation: rosedb's index keeps the caller's key slice, so a
// caller that reuses its key buffer after Put changes the key under the
// index. It asserts today's behaviour (the hazard is there), so it fails
// if rosedb starts copying keys.
func TestKeyBufferAliasing(t *testing.T) {
	opts := DefaultOptions
	opts.DirPath = t.TempDir() + "/db"
	db, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close(); os.RemoveAll(opts.DirPath) }()
	buf := []byte("key-a")
	if err := db.Put(buf, []byte("value-a")); err != nil {
		t.Fatal(err)
	}
	copy(buf, "key-b") // the caller reuses its buffer, as a loop formatting keys would
	if _, err := db.Get([]byte("key-a")); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("key-a: got err %v; the index no longer keeps the caller's slice (the hazard is gone: update DST.md)", err)
	}
	v, err := db.Get([]byte("key-b"))
	if err != nil || string(v) != "value-a" {
		t.Fatalf("key-b: %q, %v", v, err)
	}
	t.Logf("after reusing the key buffer: key-a is not found, and key-b (never written) reads key-a's value")
}
