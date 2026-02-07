package raft

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// Transport defines the interface for Raft RPC communication.
type Transport interface {
	SendRequestVote(ctx context.Context, target string, args *RequestVoteArgs) (*RequestVoteReply, error)
	SendAppendEntries(ctx context.Context, target string, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	SendInstallSnapshot(ctx context.Context, target string, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}

// Persister defines the interface for persisting Raft state.
type Persister interface {
	SaveState(state *PersistentState) error
	LoadState() (*PersistentState, error)
	SaveSnapshot(index uint64, term uint64, data []byte) error
	LoadSnapshot() (index uint64, term uint64, data []byte, err error)
}

// Node represents a single Raft consensus node.
type Node struct {
	mu sync.RWMutex

	// Configuration
	config *Config
	logger *slog.Logger

	// Persistent state (saved to stable storage)
	currentTerm uint64
	votedFor    string
	log         []LogEntry

	// Volatile state
	commitIndex uint64
	lastApplied uint64
	state       NodeState
	leaderID    string

	// Leader-only state
	nextIndex  map[string]uint64
	matchIndex map[string]uint64

	// Components
	transport Transport
	persister Persister
	applyCh   chan ApplyMsg

	// Control
	stopCh       chan struct{}
	stopped      int32
	electionTimer  *time.Timer
	heartbeatTimer *time.Timer

	// Metrics
	metrics *Metrics

	// Random source for election timeouts
	rand *rand.Rand
}

// NewNode creates a new Raft node.
func NewNode(config *Config, transport Transport, persister Persister, applyCh chan ApplyMsg, logger *slog.Logger) (*Node, error) {
	if logger == nil {
		logger = slog.Default()
	}

	n := &Node{
		config:     config,
		logger:     logger.With("component", "raft", "node_id", config.ID),
		transport:  transport,
		persister:  persister,
		applyCh:    applyCh,
		stopCh:     make(chan struct{}),
		nextIndex:  make(map[string]uint64),
		matchIndex: make(map[string]uint64),
		metrics:    &Metrics{},
		rand:       rand.New(rand.NewSource(time.Now().UnixNano())),
	}

	// Initialize log with dummy entry at index 0 (simplifies log handling)
	n.log = []LogEntry{{Index: 0, Term: 0}}

	// Load persisted state if available
	if persister != nil {
		if state, err := persister.LoadState(); err == nil && state != nil {
			n.currentTerm = state.CurrentTerm
			n.votedFor = state.VotedFor
			if len(state.Log) > 0 {
				n.log = state.Log
			}
			n.logger.Info("restored state from disk",
				"term", n.currentTerm,
				"voted_for", n.votedFor,
				"log_length", len(n.log))
		}
	}

	return n, nil
}

// Start begins the Raft consensus algorithm.
func (n *Node) Start() error {
	n.mu.Lock()
	n.state = Follower
	n.resetElectionTimer()
	n.mu.Unlock()

	go n.run()

	n.logger.Info("raft node started")
	return nil
}

// Stop halts the Raft node.
func (n *Node) Stop() error {
	if !atomic.CompareAndSwapInt32(&n.stopped, 0, 1) {
		return nil
	}
	close(n.stopCh)
	n.logger.Info("raft node stopped")
	return nil
}

// run is the main event loop.
func (n *Node) run() {
	for {
		select {
		case <-n.stopCh:
			return
		default:
		}

		n.mu.RLock()
		state := n.state
		n.mu.RUnlock()

		switch state {
		case Follower:
			n.runFollower()
		case Candidate:
			n.runCandidate()
		case Leader:
			n.runLeader()
		}
	}
}

// runFollower handles follower state.
func (n *Node) runFollower() {
	n.logger.Debug("running as follower")

	n.mu.Lock()
	if n.electionTimer == nil {
		n.resetElectionTimer()
	}
	timer := n.electionTimer
	n.mu.Unlock()

	select {
	case <-n.stopCh:
		return
	case <-timer.C:
		n.mu.Lock()
		n.logger.Info("election timeout, becoming candidate")
		n.state = Candidate
		n.mu.Unlock()
	}
}

// runCandidate handles candidate state and election.
func (n *Node) runCandidate() {
	n.mu.Lock()
	n.currentTerm++
	n.votedFor = n.config.ID
	term := n.currentTerm
	lastLogIndex, lastLogTerm := n.lastLogInfo()
	n.persist()
	n.resetElectionTimer()
	timer := n.electionTimer
	n.mu.Unlock()

	n.metrics.IncrElectionsStarted()
	n.logger.Info("starting election", "term", term)

	// Vote for self
	votes := int32(1)
	votesNeeded := (len(n.config.Peers) + 2) / 2 // Majority including self

	// Check if we already have majority (single-node cluster)
	if int(votes) >= votesNeeded {
		n.mu.Lock()
		if n.state == Candidate {
			n.logger.Info("won election", "term", term, "votes", votes)
			n.metrics.IncrElectionsWon()
			n.becomeLeader()
		}
		n.mu.Unlock()
		return
	}

	// Request votes from all peers
	var wg sync.WaitGroup
	for _, peer := range n.config.Peers {
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()

			args := &RequestVoteArgs{
				Term:         term,
				CandidateID:  n.config.ID,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}

			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()

			reply, err := n.transport.SendRequestVote(ctx, peer, args)
			if err != nil {
				n.logger.Debug("RequestVote RPC failed", "peer", peer, "error", err)
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			// Check if we're still a candidate in the same term
			if n.state != Candidate || n.currentTerm != term {
				return
			}

			// Step down if we see a higher term
			if reply.Term > n.currentTerm {
				n.stepDown(reply.Term)
				return
			}

			if reply.VoteGranted {
				newVotes := atomic.AddInt32(&votes, 1)
				n.logger.Debug("received vote", "peer", peer, "total_votes", newVotes)

				if int(newVotes) >= votesNeeded && n.state == Candidate {
					n.logger.Info("won election", "term", term, "votes", newVotes)
					n.metrics.IncrElectionsWon()
					n.becomeLeader()
				}
			}
		}(peer)
	}

	// Wait for election timeout or victory
	// Check periodically if we've won (state changed from Candidate)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			wg.Wait()
			return
		case <-timer.C:
			n.mu.Lock()
			if n.state == Candidate {
				n.logger.Debug("election timed out, retrying")
			}
			n.mu.Unlock()
			wg.Wait()
			return
		case <-ticker.C:
			n.mu.RLock()
			notCandidate := n.state != Candidate
			n.mu.RUnlock()
			if notCandidate {
				// We've won the election or stepped down
				wg.Wait()
				return
			}
		}
	}
}

// runLeader handles leader state.
func (n *Node) runLeader() {
	n.mu.Lock()
	if n.heartbeatTimer == nil {
		n.heartbeatTimer = time.NewTimer(0) // Fire immediately
	}
	timer := n.heartbeatTimer
	n.mu.Unlock()

	select {
	case <-n.stopCh:
		return
	case <-timer.C:
		n.sendHeartbeats()
		n.mu.Lock()
		if n.state == Leader {
			n.heartbeatTimer.Reset(n.config.HeartbeatInterval)
		}
		n.mu.Unlock()
	}
}

// becomeLeader transitions to leader state.
// Must be called with lock held.
func (n *Node) becomeLeader() {
	n.state = Leader
	n.leaderID = n.config.ID

	// Initialize leader state
	lastIndex := n.lastLogIndex()
	for _, peer := range n.config.Peers {
		n.nextIndex[peer] = lastIndex + 1
		n.matchIndex[peer] = 0
	}

	// Reset heartbeat timer
	n.heartbeatTimer = time.NewTimer(0)

	n.logger.Info("became leader", "term", n.currentTerm)
}

// stepDown transitions to follower state.
// Must be called with lock held.
func (n *Node) stepDown(term uint64) {
	n.currentTerm = term
	n.state = Follower
	n.votedFor = ""
	n.leaderID = ""
	n.persist()
	n.resetElectionTimer()
	n.logger.Info("stepped down to follower", "term", term)
}

// sendHeartbeats sends AppendEntries to all peers.
func (n *Node) sendHeartbeats() {
	n.mu.RLock()
	if n.state != Leader {
		n.mu.RUnlock()
		return
	}
	term := n.currentTerm
	commitIndex := n.commitIndex
	n.mu.RUnlock()

	for _, peer := range n.config.Peers {
		go n.sendAppendEntries(peer, term, commitIndex)
	}
}

// sendAppendEntries sends AppendEntries RPC to a single peer.
func (n *Node) sendAppendEntries(peer string, term uint64, commitIndex uint64) {
	n.mu.RLock()
	if n.state != Leader || n.currentTerm != term {
		n.mu.RUnlock()
		return
	}

	nextIdx := n.nextIndex[peer]
	prevLogIndex := nextIdx - 1
	prevLogTerm := uint64(0)
	if prevLogIndex > 0 && prevLogIndex < uint64(len(n.log)) {
		prevLogTerm = n.log[prevLogIndex].Term
	}

	// Prepare entries to send
	var entries []LogEntry
	if nextIdx <= uint64(len(n.log)-1) {
		end := nextIdx + uint64(n.config.MaxLogEntriesPerRPC)
		if end > uint64(len(n.log)) {
			end = uint64(len(n.log))
		}
		entries = make([]LogEntry, end-nextIdx)
		copy(entries, n.log[nextIdx:end])
	}

	args := &AppendEntriesArgs{
		Term:         term,
		LeaderID:     n.config.ID,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: commitIndex,
	}
	n.mu.RUnlock()

	n.metrics.IncrAppendEntriesSent()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	reply, err := n.transport.SendAppendEntries(ctx, peer, args)
	if err != nil {
		n.logger.Debug("AppendEntries RPC failed", "peer", peer, "error", err)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	// Check we're still leader in the same term
	if n.state != Leader || n.currentTerm != term {
		return
	}

	if reply.Term > n.currentTerm {
		n.stepDown(reply.Term)
		return
	}

	if reply.Success {
		// Update nextIndex and matchIndex
		if len(entries) > 0 {
			n.nextIndex[peer] = entries[len(entries)-1].Index + 1
			n.matchIndex[peer] = entries[len(entries)-1].Index
			n.updateCommitIndex()
		}
	} else {
		// Decrement nextIndex and retry
		// Use optimization from Raft paper section 5.3
		if reply.ConflictTerm > 0 {
			// Find the last entry with ConflictTerm
			found := false
			for i := len(n.log) - 1; i > 0; i-- {
				if n.log[i].Term == reply.ConflictTerm {
					n.nextIndex[peer] = uint64(i + 1)
					found = true
					break
				}
			}
			if !found {
				n.nextIndex[peer] = reply.ConflictIndex
			}
		} else if reply.ConflictIndex > 0 {
			n.nextIndex[peer] = reply.ConflictIndex
		} else {
			n.nextIndex[peer] = max(1, n.nextIndex[peer]-1)
		}
	}
}

// updateCommitIndex checks if we can advance commitIndex.
// Must be called with lock held.
func (n *Node) updateCommitIndex() {
	// Find the highest index replicated on a majority
	for idx := uint64(len(n.log) - 1); idx > n.commitIndex; idx-- {
		if n.log[idx].Term != n.currentTerm {
			continue // Only commit entries from current term
		}

		count := 1 // Leader has the entry
		for _, peer := range n.config.Peers {
			if n.matchIndex[peer] >= idx {
				count++
			}
		}

		if count > (len(n.config.Peers)+1)/2 {
			n.commitIndex = idx
			n.logger.Debug("commit index updated", "commit_index", n.commitIndex)
			go n.applyCommitted()
			break
		}
	}
}

// applyCommitted applies committed entries to the state machine.
func (n *Node) applyCommitted() {
	n.mu.Lock()
	defer n.mu.Unlock()

	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		entry := n.log[n.lastApplied]

		msg := ApplyMsg{
			CommandValid: true,
			Command:      entry.Command,
			CommandIndex: entry.Index,
			CommandTerm:  entry.Term,
		}

		select {
		case n.applyCh <- msg:
			n.metrics.mu.Lock()
			n.metrics.LogEntriesApplied++
			n.metrics.mu.Unlock()
		case <-n.stopCh:
			return
		}
	}
}

// HandleRequestVote processes a RequestVote RPC.
func (n *Node) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := &RequestVoteReply{Term: n.currentTerm, VoteGranted: false}

	// Reply false if term < currentTerm (§5.1)
	if args.Term < n.currentTerm {
		return reply
	}

	// Step down if we see a higher term
	if args.Term > n.currentTerm {
		n.stepDown(args.Term)
	}

	reply.Term = n.currentTerm

	// Check if we can vote for this candidate
	// Grant vote if: (votedFor is null or candidateId) AND candidate's log is at least as up-to-date (§5.2, §5.4)
	lastLogIndex, lastLogTerm := n.lastLogInfo()
	logOK := args.LastLogTerm > lastLogTerm ||
		(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)

	if (n.votedFor == "" || n.votedFor == args.CandidateID) && logOK {
		n.votedFor = args.CandidateID
		reply.VoteGranted = true
		n.persist()
		n.resetElectionTimer()
		n.logger.Debug("granted vote", "candidate", args.CandidateID, "term", args.Term)
	}

	return reply
}

// HandleAppendEntries processes an AppendEntries RPC.
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := &AppendEntriesReply{Term: n.currentTerm, Success: false}

	// Reply false if term < currentTerm (§5.1)
	if args.Term < n.currentTerm {
		return reply
	}

	// Step down if we see a higher or equal term from a leader
	if args.Term >= n.currentTerm {
		if args.Term > n.currentTerm {
			n.currentTerm = args.Term
			n.votedFor = ""
			n.persist()
		}
		n.state = Follower
		n.leaderID = args.LeaderID
		n.resetElectionTimer()
	}

	reply.Term = n.currentTerm

	// Reply false if log doesn't contain an entry at prevLogIndex whose term matches prevLogTerm (§5.3)
	if args.PrevLogIndex > 0 {
		if args.PrevLogIndex >= uint64(len(n.log)) {
			reply.ConflictIndex = uint64(len(n.log))
			reply.ConflictTerm = 0
			return reply
		}
		if n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
			reply.ConflictTerm = n.log[args.PrevLogIndex].Term
			// Find first index with conflicting term
			for i := args.PrevLogIndex; i > 0; i-- {
				if n.log[i-1].Term != reply.ConflictTerm {
					reply.ConflictIndex = i
					break
				}
			}
			return reply
		}
	}

	// Append new entries not already in the log
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + uint64(i) + 1
		if idx < uint64(len(n.log)) {
			if n.log[idx].Term != entry.Term {
				// Delete this entry and all that follow
				n.log = n.log[:idx]
				n.log = append(n.log, args.Entries[i:]...)
				break
			}
		} else {
			n.log = append(n.log, args.Entries[i:]...)
			break
		}
	}

	// Update commit index
	if args.LeaderCommit > n.commitIndex {
		n.commitIndex = min(args.LeaderCommit, n.lastLogIndex())
		go n.applyCommitted()
	}

	n.persist()
	reply.Success = true
	return reply
}

// Submit submits a command to the Raft cluster.
// Returns the index and term where the command will appear if committed, or error if not leader.
func (n *Node) Submit(command []byte) (uint64, uint64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state != Leader {
		return 0, 0, fmt.Errorf("not leader, leader is %s", n.leaderID)
	}

	entry := LogEntry{
		Index:   uint64(len(n.log)),
		Term:    n.currentTerm,
		Command: command,
	}

	n.log = append(n.log, entry)
	n.persist()

	n.logger.Debug("submitted command", "index", entry.Index, "term", entry.Term)

	// For single-node cluster (no peers), commit immediately
	if len(n.config.Peers) == 0 {
		n.updateCommitIndex()
	}

	return entry.Index, entry.Term, nil
}

// GetState returns current term and whether this node believes it's leader.
func (n *Node) GetState() (term uint64, isLeader bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.currentTerm, n.state == Leader
}

// GetLeader returns the current leader ID.
func (n *Node) GetLeader() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.leaderID
}

// GetMetrics returns current metrics.
func (n *Node) GetMetrics() map[string]uint64 {
	return n.metrics.GetSnapshot()
}

// Helper functions

func (n *Node) resetElectionTimer() {
	timeout := n.config.ElectionTimeout + time.Duration(n.rand.Int63n(int64(n.config.ElectionTimeout)))
	if n.electionTimer == nil {
		n.electionTimer = time.NewTimer(timeout)
	} else {
		// Properly stop and drain the timer before resetting
		if !n.electionTimer.Stop() {
			select {
			case <-n.electionTimer.C:
			default:
			}
		}
		n.electionTimer.Reset(timeout)
	}
}

func (n *Node) lastLogIndex() uint64 {
	return uint64(len(n.log) - 1)
}

func (n *Node) lastLogInfo() (index uint64, term uint64) {
	idx := len(n.log) - 1
	return uint64(idx), n.log[idx].Term
}

func (n *Node) persist() {
	if n.persister == nil {
		return
	}

	state := &PersistentState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Log:         n.log,
	}

	if err := n.persister.SaveState(state); err != nil {
		n.logger.Error("failed to persist state", "error", err)
	}
}
