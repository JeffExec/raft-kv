// Package store implements the key-value state machine for Raft.
package store

import (
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
)

var (
	ErrKeyNotFound = errors.New("store: key not found")
	ErrInvalidOp   = errors.New("store: invalid operation")
)

// OpType represents the type of operation.
type OpType string

const (
	OpGet    OpType = "get"
	OpPut    OpType = "put"
	OpDelete OpType = "delete"
)

// Command represents a state machine command.
type Command struct {
	Op    OpType `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

// Result represents the result of applying a command.
type Result struct {
	Value string `json:"value,omitempty"`
	Error string `json:"error,omitempty"`
}

// Store is a thread-safe in-memory key-value store.
type Store struct {
	mu     sync.RWMutex
	data   map[string]string
	logger *slog.Logger

	// Track applied index for idempotency
	lastAppliedIndex uint64
}

// New creates a new Store.
func New(logger *slog.Logger) *Store {
	if logger == nil {
		logger = slog.Default()
	}
	return &Store{
		data:   make(map[string]string),
		logger: logger.With("component", "store"),
	}
}

// Apply applies a command to the state machine.
// This is called by Raft after the command is committed.
func (s *Store) Apply(index uint64, command []byte) *Result {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Idempotency check
	if index <= s.lastAppliedIndex {
		s.logger.Debug("skipping already applied command", "index", index)
		return &Result{}
	}

	var cmd Command
	if err := json.Unmarshal(command, &cmd); err != nil {
		return &Result{Error: "invalid command format: " + err.Error()}
	}

	var result *Result

	switch cmd.Op {
	case OpGet:
		result = s.get(cmd.Key)
	case OpPut:
		result = s.put(cmd.Key, cmd.Value)
	case OpDelete:
		result = s.delete(cmd.Key)
	default:
		result = &Result{Error: "unknown operation: " + string(cmd.Op)}
	}

	s.lastAppliedIndex = index
	s.logger.Debug("applied command", "index", index, "op", cmd.Op, "key", cmd.Key)

	return result
}

// get retrieves a value from the store.
func (s *Store) get(key string) *Result {
	value, exists := s.data[key]
	if !exists {
		return &Result{Error: ErrKeyNotFound.Error()}
	}
	return &Result{Value: value}
}

// put stores a key-value pair.
func (s *Store) put(key, value string) *Result {
	s.data[key] = value
	return &Result{}
}

// delete removes a key from the store.
func (s *Store) delete(key string) *Result {
	if _, exists := s.data[key]; !exists {
		return &Result{Error: ErrKeyNotFound.Error()}
	}
	delete(s.data, key)
	return &Result{}
}

// Get retrieves a value without going through Raft.
// Use for read-only operations that can tolerate stale data.
func (s *Store) Get(key string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	value, exists := s.data[key]
	if !exists {
		return "", ErrKeyNotFound
	}
	return value, nil
}

// Snapshot returns a serialized snapshot of the store.
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	snapshot := struct {
		Data             map[string]string `json:"data"`
		LastAppliedIndex uint64            `json:"last_applied_index"`
	}{
		Data:             s.data,
		LastAppliedIndex: s.lastAppliedIndex,
	}

	return json.Marshal(snapshot)
}

// Restore restores the store from a snapshot.
func (s *Store) Restore(data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var snapshot struct {
		Data             map[string]string `json:"data"`
		LastAppliedIndex uint64            `json:"last_applied_index"`
	}

	if err := json.Unmarshal(data, &snapshot); err != nil {
		return err
	}

	s.data = snapshot.Data
	s.lastAppliedIndex = snapshot.LastAppliedIndex

	s.logger.Info("restored from snapshot", "keys", len(s.data), "last_index", s.lastAppliedIndex)
	return nil
}

// Len returns the number of keys in the store.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// Keys returns all keys in the store.
func (s *Store) Keys() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	return keys
}

// EncodeCommand encodes a command for submission to Raft.
func EncodeCommand(op OpType, key, value string) ([]byte, error) {
	return json.Marshal(Command{
		Op:    op,
		Key:   key,
		Value: value,
	})
}
