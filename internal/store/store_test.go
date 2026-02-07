package store

import (
	"encoding/json"
	"testing"
)

func TestPutAndGet(t *testing.T) {
	s := New(nil)

	// Apply a put command
	cmd, _ := EncodeCommand(OpPut, "key1", "value1")
	result := s.Apply(1, cmd)

	if result.Error != "" {
		t.Fatalf("put failed: %s", result.Error)
	}

	// Get the value
	value, err := s.Get("key1")
	if err != nil {
		t.Fatalf("get failed: %v", err)
	}

	if value != "value1" {
		t.Errorf("expected value1, got %s", value)
	}
}

func TestDelete(t *testing.T) {
	s := New(nil)

	// Put a key
	cmd, _ := EncodeCommand(OpPut, "key1", "value1")
	s.Apply(1, cmd)

	// Delete the key
	cmd, _ = EncodeCommand(OpDelete, "key1", "")
	result := s.Apply(2, cmd)

	if result.Error != "" {
		t.Fatalf("delete failed: %s", result.Error)
	}

	// Verify key is gone
	_, err := s.Get("key1")
	if err != ErrKeyNotFound {
		t.Error("expected key not found error")
	}
}

func TestDeleteNonExistent(t *testing.T) {
	s := New(nil)

	cmd, _ := EncodeCommand(OpDelete, "nonexistent", "")
	result := s.Apply(1, cmd)

	if result.Error != ErrKeyNotFound.Error() {
		t.Errorf("expected key not found error, got: %s", result.Error)
	}
}

func TestIdempotency(t *testing.T) {
	s := New(nil)

	// Apply command at index 1
	cmd, _ := EncodeCommand(OpPut, "key1", "value1")
	s.Apply(1, cmd)

	// Apply different command at same index (should be ignored)
	cmd2, _ := EncodeCommand(OpPut, "key1", "value2")
	s.Apply(1, cmd2)

	// Value should still be value1
	value, _ := s.Get("key1")
	if value != "value1" {
		t.Errorf("idempotency failed: expected value1, got %s", value)
	}
}

func TestSnapshotAndRestore(t *testing.T) {
	s := New(nil)

	// Add some data
	cmd, _ := EncodeCommand(OpPut, "key1", "value1")
	s.Apply(1, cmd)
	cmd, _ = EncodeCommand(OpPut, "key2", "value2")
	s.Apply(2, cmd)
	cmd, _ = EncodeCommand(OpPut, "key3", "value3")
	s.Apply(3, cmd)

	// Take snapshot
	snapshot, err := s.Snapshot()
	if err != nil {
		t.Fatalf("snapshot failed: %v", err)
	}

	// Create new store and restore
	s2 := New(nil)
	if err := s2.Restore(snapshot); err != nil {
		t.Fatalf("restore failed: %v", err)
	}

	// Verify data
	for key, expected := range map[string]string{"key1": "value1", "key2": "value2", "key3": "value3"} {
		value, err := s2.Get(key)
		if err != nil {
			t.Errorf("get %s failed: %v", key, err)
		}
		if value != expected {
			t.Errorf("expected %s=%s, got %s", key, expected, value)
		}
	}
}

func TestInvalidCommand(t *testing.T) {
	s := New(nil)

	result := s.Apply(1, []byte("invalid json"))

	if result.Error == "" {
		t.Error("expected error for invalid command")
	}
}

func TestUnknownOperation(t *testing.T) {
	s := New(nil)

	cmd, _ := json.Marshal(Command{
		Op:  "unknown",
		Key: "key1",
	})

	result := s.Apply(1, cmd)

	if result.Error == "" {
		t.Error("expected error for unknown operation")
	}
}

func TestKeys(t *testing.T) {
	s := New(nil)

	// Add keys
	for i, key := range []string{"a", "b", "c"} {
		cmd, _ := EncodeCommand(OpPut, key, "value")
		s.Apply(uint64(i+1), cmd)
	}

	keys := s.Keys()
	if len(keys) != 3 {
		t.Errorf("expected 3 keys, got %d", len(keys))
	}
}

func TestLen(t *testing.T) {
	s := New(nil)

	if s.Len() != 0 {
		t.Error("expected empty store")
	}

	cmd, _ := EncodeCommand(OpPut, "key1", "value1")
	s.Apply(1, cmd)

	if s.Len() != 1 {
		t.Errorf("expected 1 key, got %d", s.Len())
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := New(nil)

	// Concurrent puts
	done := make(chan bool)
	for i := 0; i < 100; i++ {
		go func(idx int) {
			cmd, _ := EncodeCommand(OpPut, "key", "value")
			s.Apply(uint64(idx+1), cmd)
			done <- true
		}(i)
	}

	for i := 0; i < 100; i++ {
		<-done
	}

	// Store should still be valid
	if s.Len() != 1 {
		t.Errorf("expected 1 key after concurrent puts, got %d", s.Len())
	}
}

func BenchmarkPut(b *testing.B) {
	s := New(nil)

	for i := 0; i < b.N; i++ {
		cmd, _ := EncodeCommand(OpPut, "key", "value")
		s.Apply(uint64(i+1), cmd)
	}
}

func BenchmarkGet(b *testing.B) {
	s := New(nil)
	cmd, _ := EncodeCommand(OpPut, "key", "value")
	s.Apply(1, cmd)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Get("key")
	}
}
