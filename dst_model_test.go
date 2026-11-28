package rosedb

import "testing"

// TestModelBytesPerSyncWindow: D4's durable point is only what rosedb
// must have synced. With BytesPerSync 100 and ops of 60 and 50 model
// bytes, rosedb (whose chunks are larger) may have synced at the first
// op and not since: the second need not be durable, the first must be.
// Fails if the model claims the second (counting from its own last
// durable point, as it once did), or nothing.
func TestModelBytesPerSyncWindow(t *testing.T) {
	m := newModel(cfg{keys: 4, bytesPerSync: 100})
	put := func(k, size int) {
		id := m.newValue(k, size)
		i := m.invoke("put", []kv{{k, id}})
		m.acked(i, false)
	}
	put(0, 60-3) // 3 bytes of key
	if m.durable != 0 {
		t.Fatalf("after 60 bytes, durable %d, want 0", m.durable)
	}
	put(1, 50-3)
	if m.durable != 1 {
		t.Fatalf("after 60+50 bytes, durable %d, want 1 (the first op: rosedb synced at one of the two)", m.durable)
	}
	m.opened() // a new instance's count starts at its Open
	put(2, 50-3)
	if m.durable != 1 {
		t.Fatalf("a new instance's 50 bytes moved durable to %d", m.durable)
	}
}
