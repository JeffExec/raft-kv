// Package transport implements the RPC layer for Raft node communication.
// Uses HTTP/JSON for simplicity. Can be swapped for gRPC in production.
package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/openclaw/raft-kv/internal/raft"
)

// HTTPTransport implements raft.Transport using HTTP/JSON.
type HTTPTransport struct {
	mu       sync.RWMutex
	address  string
	peers    map[string]string // node ID -> address
	handler  *RaftHandler
	server   *http.Server
	client   *http.Client
	logger   *slog.Logger
}

// RaftHandler handles incoming Raft RPCs.
type RaftHandler struct {
	node *raft.Node
}

// NewHTTPTransport creates a new HTTP transport.
func NewHTTPTransport(address string, peers map[string]string, logger *slog.Logger) *HTTPTransport {
	if logger == nil {
		logger = slog.Default()
	}

	return &HTTPTransport{
		address: address,
		peers:   peers,
		client: &http.Client{
			Timeout: 500 * time.Millisecond,
			Transport: &http.Transport{
				DialContext: (&net.Dialer{
					Timeout: 100 * time.Millisecond,
				}).DialContext,
				MaxIdleConnsPerHost: 10,
				IdleConnTimeout:     30 * time.Second,
			},
		},
		logger: logger.With("component", "transport"),
	}
}

// SetNode sets the Raft node for handling incoming RPCs.
func (t *HTTPTransport) SetNode(node *raft.Node) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.handler = &RaftHandler{node: node}
}

// Start starts the HTTP server.
func (t *HTTPTransport) Start() error {
	mux := http.NewServeMux()
	mux.HandleFunc("/raft/request-vote", t.handleRequestVote)
	mux.HandleFunc("/raft/append-entries", t.handleAppendEntries)
	mux.HandleFunc("/raft/install-snapshot", t.handleInstallSnapshot)

	t.server = &http.Server{
		Addr:         t.address,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
	}

	listener, err := net.Listen("tcp", t.address)
	if err != nil {
		return fmt.Errorf("transport: failed to listen: %w", err)
	}

	go func() {
		if err := t.server.Serve(listener); err != http.ErrServerClosed {
			t.logger.Error("transport server error", "error", err)
		}
	}()

	t.logger.Info("transport started", "address", t.address)
	return nil
}

// Stop stops the HTTP server.
func (t *HTTPTransport) Stop() error {
	if t.server != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return t.server.Shutdown(ctx)
	}
	return nil
}

// SendRequestVote implements raft.Transport.
func (t *HTTPTransport) SendRequestVote(ctx context.Context, target string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	t.mu.RLock()
	addr, ok := t.peers[target]
	t.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown peer: %s", target)
	}

	var reply raft.RequestVoteReply
	if err := t.sendRPC(ctx, addr, "/raft/request-vote", args, &reply); err != nil {
		return nil, err
	}
	return &reply, nil
}

// SendAppendEntries implements raft.Transport.
func (t *HTTPTransport) SendAppendEntries(ctx context.Context, target string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	t.mu.RLock()
	addr, ok := t.peers[target]
	t.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown peer: %s", target)
	}

	var reply raft.AppendEntriesReply
	if err := t.sendRPC(ctx, addr, "/raft/append-entries", args, &reply); err != nil {
		return nil, err
	}
	return &reply, nil
}

// SendInstallSnapshot implements raft.Transport.
func (t *HTTPTransport) SendInstallSnapshot(ctx context.Context, target string, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	t.mu.RLock()
	addr, ok := t.peers[target]
	t.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown peer: %s", target)
	}

	var reply raft.InstallSnapshotReply
	if err := t.sendRPC(ctx, addr, "/raft/install-snapshot", args, &reply); err != nil {
		return nil, err
	}
	return &reply, nil
}

// sendRPC sends an RPC request to the target address.
func (t *HTTPTransport) sendRPC(ctx context.Context, addr, path string, args any, reply any) error {
	body, err := json.Marshal(args)
	if err != nil {
		return fmt.Errorf("failed to marshal request: %w", err)
	}

	url := fmt.Sprintf("http://%s%s", addr, path)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := t.client.Do(req)
	if err != nil {
		return fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("RPC failed with status %d: %s", resp.StatusCode, string(bodyBytes))
	}

	if err := json.NewDecoder(resp.Body).Decode(reply); err != nil {
		return fmt.Errorf("failed to decode response: %w", err)
	}

	return nil
}

// AddPeer adds a new peer to the transport.
func (t *HTTPTransport) AddPeer(id, address string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.peers[id] = address
	t.logger.Info("added peer", "id", id, "address", address)
}

// RemovePeer removes a peer from the transport.
func (t *HTTPTransport) RemovePeer(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.peers, id)
	t.logger.Info("removed peer", "id", id)
}

// HTTP handlers

func (t *HTTPTransport) handleRequestVote(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	t.mu.RLock()
	handler := t.handler
	t.mu.RUnlock()

	if handler == nil || handler.node == nil {
		http.Error(w, "node not ready", http.StatusServiceUnavailable)
		return
	}

	var args raft.RequestVoteArgs
	if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	reply := handler.node.HandleRequestVote(&args)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(reply)
}

func (t *HTTPTransport) handleAppendEntries(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	t.mu.RLock()
	handler := t.handler
	t.mu.RUnlock()

	if handler == nil || handler.node == nil {
		http.Error(w, "node not ready", http.StatusServiceUnavailable)
		return
	}

	var args raft.AppendEntriesArgs
	if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	reply := handler.node.HandleAppendEntries(&args)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(reply)
}

func (t *HTTPTransport) handleInstallSnapshot(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// TODO: Implement when snapshot support is complete
	http.Error(w, "not implemented", http.StatusNotImplemented)
}
