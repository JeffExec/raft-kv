// Package raft implements the Raft consensus algorithm.
// Based on "In Search of an Understandable Consensus Algorithm" by Ongaro and Ousterhout.
package raft

import (
	"sync"
	"time"
)

// NodeState represents the current state of a Raft node.
type NodeState int

const (
	Follower NodeState = iota
	Candidate
	Leader
)

func (s NodeState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// LogEntry represents a single entry in the Raft log.
type LogEntry struct {
	Index   uint64 // Log position (1-indexed per Raft paper)
	Term    uint64 // Term when entry was received by leader
	Command []byte // Command for state machine
}

// PersistentState contains state that must survive restarts.
// Per Raft paper section 5.2
type PersistentState struct {
	CurrentTerm uint64     // Latest term server has seen
	VotedFor    string     // CandidateID that received vote in current term (empty if none)
	Log         []LogEntry // Log entries
}

// VolatileState contains state that can be rebuilt after restart.
type VolatileState struct {
	CommitIndex uint64 // Index of highest log entry known to be committed
	LastApplied uint64 // Index of highest log entry applied to state machine
}

// LeaderState contains volatile state on leaders (reinitialized after election).
type LeaderState struct {
	NextIndex  map[string]uint64 // For each server, index of next log entry to send
	MatchIndex map[string]uint64 // For each server, index of highest log entry known to be replicated
}

// Config holds configuration for a Raft node.
type Config struct {
	ID                 string        // Unique identifier for this node
	Peers              []string      // List of peer node IDs
	ElectionTimeout    time.Duration // Base election timeout
	HeartbeatInterval  time.Duration // How often leader sends heartbeats
	DataDir            string        // Directory for persistent storage
	MaxLogEntriesPerRPC int          // Max entries per AppendEntries RPC
}

// DefaultConfig returns a configuration with sensible defaults.
func DefaultConfig(id string, peers []string, dataDir string) *Config {
	return &Config{
		ID:                 id,
		Peers:              peers,
		ElectionTimeout:    150 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		DataDir:            dataDir,
		MaxLogEntriesPerRPC: 100,
	}
}

// ApplyMsg is sent to the state machine when a command is committed.
type ApplyMsg struct {
	CommandValid bool
	Command      []byte
	CommandIndex uint64
	CommandTerm  uint64
}

// RequestVoteArgs contains arguments for RequestVote RPC.
// Per Raft paper Figure 2.
type RequestVoteArgs struct {
	Term         uint64 // Candidate's term
	CandidateID  string // Candidate requesting vote
	LastLogIndex uint64 // Index of candidate's last log entry
	LastLogTerm  uint64 // Term of candidate's last log entry
}

// RequestVoteReply contains results for RequestVote RPC.
type RequestVoteReply struct {
	Term        uint64 // CurrentTerm, for candidate to update itself
	VoteGranted bool   // True means candidate received vote
}

// AppendEntriesArgs contains arguments for AppendEntries RPC.
// Per Raft paper Figure 2.
type AppendEntriesArgs struct {
	Term         uint64     // Leader's term
	LeaderID     string     // So follower can redirect clients
	PrevLogIndex uint64     // Index of log entry immediately preceding new ones
	PrevLogTerm  uint64     // Term of prevLogIndex entry
	Entries      []LogEntry // Log entries to store (empty for heartbeat)
	LeaderCommit uint64     // Leader's commitIndex
}

// AppendEntriesReply contains results for AppendEntries RPC.
type AppendEntriesReply struct {
	Term          uint64 // CurrentTerm, for leader to update itself
	Success       bool   // True if follower contained entry matching prevLogIndex and prevLogTerm
	ConflictIndex uint64 // Optimization: index of conflicting entry (if any)
	ConflictTerm  uint64 // Optimization: term of conflicting entry
}

// InstallSnapshotArgs contains arguments for InstallSnapshot RPC.
type InstallSnapshotArgs struct {
	Term              uint64 // Leader's term
	LeaderID          string // So follower can redirect clients
	LastIncludedIndex uint64 // Index of last log entry included in snapshot
	LastIncludedTerm  uint64 // Term of lastIncludedIndex
	Data              []byte // Raw bytes of the snapshot
}

// InstallSnapshotReply contains results for InstallSnapshot RPC.
type InstallSnapshotReply struct {
	Term uint64 // CurrentTerm, for leader to update itself
}

// Metrics tracks Raft performance metrics.
type Metrics struct {
	mu                sync.RWMutex
	ElectionsStarted  uint64
	ElectionsWon      uint64
	AppendEntriesSent uint64
	VotesRequested    uint64
	LogEntriesApplied uint64
}

func (m *Metrics) IncrElectionsStarted() {
	m.mu.Lock()
	m.ElectionsStarted++
	m.mu.Unlock()
}

func (m *Metrics) IncrElectionsWon() {
	m.mu.Lock()
	m.ElectionsWon++
	m.mu.Unlock()
}

func (m *Metrics) IncrAppendEntriesSent() {
	m.mu.Lock()
	m.AppendEntriesSent++
	m.mu.Unlock()
}

func (m *Metrics) GetSnapshot() map[string]uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return map[string]uint64{
		"elections_started":   m.ElectionsStarted,
		"elections_won":       m.ElectionsWon,
		"append_entries_sent": m.AppendEntriesSent,
		"votes_requested":     m.VotesRequested,
		"log_entries_applied": m.LogEntriesApplied,
	}
}
