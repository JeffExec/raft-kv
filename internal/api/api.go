// Package api implements the HTTP API for the key-value store.
package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/openclaw/raft-kv/internal/raft"
	"github.com/openclaw/raft-kv/internal/store"
)

// Server provides the HTTP API for the KV store.
type Server struct {
	mu        sync.RWMutex
	node      *raft.Node
	store     *store.Store
	address   string
	server    *http.Server
	applyCh   chan raft.ApplyMsg
	logger    *slog.Logger
	
	// Pending client requests waiting for commit
	pending   map[uint64]chan *store.Result
	pendingMu sync.Mutex
}

// Config holds API server configuration.
type Config struct {
	Address string
}

// New creates a new API server.
func New(address string, node *raft.Node, kvstore *store.Store, applyCh chan raft.ApplyMsg, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}

	return &Server{
		address:  address,
		node:     node,
		store:    kvstore,
		applyCh:  applyCh,
		logger:   logger.With("component", "api"),
		pending:  make(map[uint64]chan *store.Result),
	}
}

// Start starts the API server.
func (s *Server) Start() error {
	mux := http.NewServeMux()
	
	// KV operations
	mux.HandleFunc("/kv/", s.handleKV)
	mux.HandleFunc("/kv", s.handleKV)
	
	// Cluster info
	mux.HandleFunc("/status", s.handleStatus)
	mux.HandleFunc("/metrics", s.handleMetrics)
	
	s.server = &http.Server{
		Addr:         s.address,
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	// Start apply loop
	go s.applyLoop()

	go func() {
		s.logger.Info("API server starting", "address", s.address)
		if err := s.server.ListenAndServe(); err != http.ErrServerClosed {
			s.logger.Error("API server error", "error", err)
		}
	}()

	return nil
}

// Stop stops the API server.
func (s *Server) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.server.Shutdown(ctx)
}

// applyLoop reads committed commands and applies them to the store.
func (s *Server) applyLoop() {
	for msg := range s.applyCh {
		if !msg.CommandValid {
			continue
		}

		result := s.store.Apply(msg.CommandIndex, msg.Command)

		// Notify any waiting client
		s.pendingMu.Lock()
		if ch, ok := s.pending[msg.CommandIndex]; ok {
			select {
			case ch <- result:
			default:
			}
			delete(s.pending, msg.CommandIndex)
		}
		s.pendingMu.Unlock()
	}
}

// handleKV handles key-value operations.
func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	// Extract key from path
	key := r.URL.Path[len("/kv/"):]
	if key == "" && r.Method != http.MethodGet {
		http.Error(w, "key required", http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodGet:
		s.handleGet(w, r, key)
	case http.MethodPut, http.MethodPost:
		s.handlePut(w, r, key)
	case http.MethodDelete:
		s.handleDelete(w, r, key)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// handleGet retrieves a value.
func (s *Server) handleGet(w http.ResponseWriter, r *http.Request, key string) {
	// For strong consistency, we could route through Raft
	// For now, allow stale reads directly from the store
	
	if key == "" {
		// List all keys
		keys := s.store.Keys()
		writeJSON(w, http.StatusOK, map[string]any{"keys": keys, "count": len(keys)})
		return
	}

	value, err := s.store.Get(key)
	if err != nil {
		if err == store.ErrKeyNotFound {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "key not found"})
		} else {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		}
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"key": key, "value": value})
}

// handlePut stores a value.
func (s *Server) handlePut(w http.ResponseWriter, r *http.Request, key string) {
	// Parse request body
	var req struct {
		Value string `json:"value"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	// Encode command
	cmd, err := store.EncodeCommand(store.OpPut, key, req.Value)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	// Submit to Raft
	result, err := s.submitAndWait(cmd, 5*time.Second)
	if err != nil {
		// Check if it's a "not leader" error
		if leader := s.node.GetLeader(); leader != "" {
			writeJSON(w, http.StatusTemporaryRedirect, map[string]string{
				"error":  err.Error(),
				"leader": leader,
			})
		} else {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		}
		return
	}

	if result.Error != "" {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": result.Error})
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"key": key, "status": "ok"})
}

// handleDelete removes a key.
func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request, key string) {
	// Encode command
	cmd, err := store.EncodeCommand(store.OpDelete, key, "")
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	// Submit to Raft
	result, err := s.submitAndWait(cmd, 5*time.Second)
	if err != nil {
		if leader := s.node.GetLeader(); leader != "" {
			writeJSON(w, http.StatusTemporaryRedirect, map[string]string{
				"error":  err.Error(),
				"leader": leader,
			})
		} else {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		}
		return
	}

	if result.Error != "" {
		if result.Error == store.ErrKeyNotFound.Error() {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "key not found"})
		} else {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": result.Error})
		}
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"key": key, "status": "deleted"})
}

// submitAndWait submits a command to Raft and waits for it to be applied.
func (s *Server) submitAndWait(cmd []byte, timeout time.Duration) (*store.Result, error) {
	index, _, err := s.node.Submit(cmd)
	if err != nil {
		return nil, err
	}

	// Create channel to wait for result
	resultCh := make(chan *store.Result, 1)
	
	s.pendingMu.Lock()
	s.pending[index] = resultCh
	s.pendingMu.Unlock()

	// Wait for result with timeout
	select {
	case result := <-resultCh:
		return result, nil
	case <-time.After(timeout):
		s.pendingMu.Lock()
		delete(s.pending, index)
		s.pendingMu.Unlock()
		return nil, context.DeadlineExceeded
	}
}

// handleStatus returns cluster status.
func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	term, isLeader := s.node.GetState()
	leader := s.node.GetLeader()

	status := map[string]any{
		"term":      term,
		"is_leader": isLeader,
		"leader":    leader,
		"store_size": s.store.Len(),
	}

	writeJSON(w, http.StatusOK, status)
}

// handleMetrics returns Raft metrics.
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	metrics := s.node.GetMetrics()
	writeJSON(w, http.StatusOK, metrics)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
