package wal

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/openclaw/raft-kv/internal/raft"
)

func TestSaveAndLoadState(t *testing.T) {
	dir := t.TempDir()

	w, err := New(dir, nil)
	if err != nil {
		t.Fatalf("failed to create WAL: %v", err)
	}
	defer w.Close()

	// Save state
	state := &raft.PersistentState{
		CurrentTerm: 5,
		VotedFor:    "node2",
		Log: []raft.LogEntry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 1, Command: []byte("cmd1")},
			{Index: 2, Term: 2, Command: []byte("cmd2")},
		},
	}

	if err := w.SaveState(state); err != nil {
		t.Fatalf("failed to save state: %v", err)
	}

	// Load state
	loaded, err := w.LoadState()
	if err != nil {
		t.Fatalf("failed to load state: %v", err)
	}

	if loaded.CurrentTerm != state.CurrentTerm {
		t.Errorf("term mismatch: expected %d, got %d", state.CurrentTerm, loaded.CurrentTerm)
	}

	if loaded.VotedFor != state.VotedFor {
		t.Errorf("votedFor mismatch: expected %s, got %s", state.VotedFor, loaded.VotedFor)
	}

	if len(loaded.Log) != len(state.Log) {
		t.Errorf("log length mismatch: expected %d, got %d", len(state.Log), len(loaded.Log))
	}

	for i := range state.Log {
		if loaded.Log[i].Index != state.Log[i].Index {
			t.Errorf("log[%d].Index mismatch", i)
		}
		if loaded.Log[i].Term != state.Log[i].Term {
			t.Errorf("log[%d].Term mismatch", i)
		}
		if string(loaded.Log[i].Command) != string(state.Log[i].Command) {
			t.Errorf("log[%d].Command mismatch", i)
		}
	}
}

func TestEmptyWAL(t *testing.T) {
	dir := t.TempDir()

	w, err := New(dir, nil)
	if err != nil {
		t.Fatalf("failed to create WAL: %v", err)
	}
	defer w.Close()

	state, err := w.LoadState()
	if err != nil {
		t.Fatalf("failed to load state: %v", err)
	}

	if state != nil {
		t.Error("expected nil state for empty WAL")
	}
}

func TestSaveAndLoadSnapshot(t *testing.T) {
	dir := t.TempDir()

	w, err := New(dir, nil)
	if err != nil {
		t.Fatalf("failed to create WAL: %v", err)
	}
	defer w.Close()

	// Save snapshot
	snapshotData := []byte(`{"data":{"key1":"value1"},"last_applied_index":10}`)
	if err := w.SaveSnapshot(10, 3, snapshotData); err != nil {
		t.Fatalf("failed to save snapshot: %v", err)
	}

	// Load snapshot
	index, term, data, err := w.LoadSnapshot()
	if err != nil {
		t.Fatalf("failed to load snapshot: %v", err)
	}

	if index != 10 {
		t.Errorf("expected index 10, got %d", index)
	}
	if term != 3 {
		t.Errorf("expected term 3, got %d", term)
	}
	if string(data) != string(snapshotData) {
		t.Errorf("data mismatch")
	}
}

func TestNoSnapshot(t *testing.T) {
	dir := t.TempDir()

	w, err := New(dir, nil)
	if err != nil {
		t.Fatalf("failed to create WAL: %v", err)
	}
	defer w.Close()

	index, term, data, err := w.LoadSnapshot()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if index != 0 || term != 0 || data != nil {
		t.Error("expected zero values for missing snapshot")
	}
}

func TestMultipleStateWrites(t *testing.T) {
	dir := t.TempDir()

	w, err := New(dir, nil)
	if err != nil {
		t.Fatalf("failed to create WAL: %v", err)
	}
	defer w.Close()

	// Write multiple states
	for i := uint64(1); i <= 5; i++ {
		state := &raft.PersistentState{
			CurrentTerm: i,
			VotedFor:    "node1",
			Log:         []raft.LogEntry{{Index: 0, Term: 0}},
		}
		if err := w.SaveState(state); err != nil {
			t.Fatalf("failed to save state %d: %v", i, err)
		}
	}

	// Load should return last state
	loaded, err := w.LoadState()
	if err != nil {
		t.Fatalf("failed to load state: %v", err)
	}

	if loaded.CurrentTerm != 5 {
		t.Errorf("expected term 5, got %d", loaded.CurrentTerm)
	}
}

func TestWALRecovery(t *testing.T) {
	dir := t.TempDir()

	// Create WAL and write state
	w1, err := New(dir, nil)
	if err != nil {
		t.Fatalf("failed to create WAL: %v", err)
	}

	state := &raft.PersistentState{
		CurrentTerm: 10,
		VotedFor:    "node3",
		Log: []raft.LogEntry{
			{Index: 0, Term: 0},
			{Index: 1, Term: 5, Command: []byte("command")},
		},
	}
	if err := w1.SaveState(state); err != nil {
		t.Fatalf("failed to save state: %v", err)
	}
	w1.Close()

	// Reopen WAL (simulating restart)
	w2, err := New(dir, nil)
	if err != nil {
		t.Fatalf("failed to reopen WAL: %v", err)
	}
	defer w2.Close()

	loaded, err := w2.LoadState()
	if err != nil {
		t.Fatalf("failed to load state after recovery: %v", err)
	}

	if loaded.CurrentTerm != 10 {
		t.Errorf("expected term 10 after recovery, got %d", loaded.CurrentTerm)
	}
	if loaded.VotedFor != "node3" {
		t.Errorf("expected votedFor node3, got %s", loaded.VotedFor)
	}
	if len(loaded.Log) != 2 {
		t.Errorf("expected 2 log entries, got %d", len(loaded.Log))
	}
}

func TestCorruptedWAL(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, walFileName)

	// Create a corrupted WAL file
	f, err := os.Create(walPath)
	if err != nil {
		t.Fatal(err)
	}
	f.Write([]byte("corrupted data"))
	f.Close()

	_, err = New(dir, nil)
	// Should either return error or handle gracefully
	if err == nil {
		t.Log("WAL handled corrupted file gracefully")
	}
}

func TestLargeLog(t *testing.T) {
	dir := t.TempDir()

	w, err := New(dir, nil)
	if err != nil {
		t.Fatalf("failed to create WAL: %v", err)
	}
	defer w.Close()

	// Create large log
	log := make([]raft.LogEntry, 1001)
	log[0] = raft.LogEntry{Index: 0, Term: 0}
	for i := 1; i < 1001; i++ {
		log[i] = raft.LogEntry{
			Index:   uint64(i),
			Term:    uint64(i / 100),
			Command: []byte("this is a test command with some data"),
		}
	}

	state := &raft.PersistentState{
		CurrentTerm: 10,
		VotedFor:    "node1",
		Log:         log,
	}

	if err := w.SaveState(state); err != nil {
		t.Fatalf("failed to save large state: %v", err)
	}

	loaded, err := w.LoadState()
	if err != nil {
		t.Fatalf("failed to load large state: %v", err)
	}

	if len(loaded.Log) != 1001 {
		t.Errorf("expected 1001 log entries, got %d", len(loaded.Log))
	}
}

func BenchmarkSaveState(b *testing.B) {
	dir := b.TempDir()
	w, _ := New(dir, nil)
	defer w.Close()

	state := &raft.PersistentState{
		CurrentTerm: 1,
		VotedFor:    "node1",
		Log:         make([]raft.LogEntry, 100),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		state.CurrentTerm = uint64(i)
		w.SaveState(state)
	}
}
