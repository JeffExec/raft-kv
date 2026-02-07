package raft

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// mockTransport implements Transport for testing.
type mockTransport struct {
	mu       sync.Mutex
	nodes    map[string]*Node
	partitioned map[string]bool // nodes that are partitioned from the network
	delayed     map[string]time.Duration // artificial delay per node
}

func newMockTransport() *mockTransport {
	return &mockTransport{
		nodes:       make(map[string]*Node),
		partitioned: make(map[string]bool),
		delayed:     make(map[string]time.Duration),
	}
}

func (t *mockTransport) AddNode(id string, node *Node) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.nodes[id] = node
}

func (t *mockTransport) Partition(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.partitioned[id] = true
}

func (t *mockTransport) Heal(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.partitioned, id)
}

func (t *mockTransport) SetDelay(id string, delay time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.delayed[id] = delay
}

func (t *mockTransport) SendRequestVote(ctx context.Context, target string, args *RequestVoteArgs) (*RequestVoteReply, error) {
	t.mu.Lock()
	node := t.nodes[target]
	targetPartitioned := t.partitioned[target]
	sourcePartitioned := t.partitioned[args.CandidateID] // Source is also partitioned
	delay := t.delayed[target]
	t.mu.Unlock()

	if targetPartitioned || sourcePartitioned || node == nil {
		return nil, context.DeadlineExceeded
	}

	if delay > 0 {
		time.Sleep(delay)
	}

	return node.HandleRequestVote(args), nil
}

func (t *mockTransport) SendAppendEntries(ctx context.Context, target string, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	t.mu.Lock()
	node := t.nodes[target]
	targetPartitioned := t.partitioned[target]
	sourcePartitioned := t.partitioned[args.LeaderID] // Source is also partitioned
	delay := t.delayed[target]
	t.mu.Unlock()

	if targetPartitioned || sourcePartitioned || node == nil {
		return nil, context.DeadlineExceeded
	}

	if delay > 0 {
		time.Sleep(delay)
	}

	return node.HandleAppendEntries(args), nil
}

func (t *mockTransport) SendInstallSnapshot(ctx context.Context, target string, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return &InstallSnapshotReply{Term: 0}, nil
}

// mockPersister implements Persister for testing.
type mockPersister struct {
	mu    sync.Mutex
	state *PersistentState
}

func (p *mockPersister) SaveState(state *PersistentState) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = &PersistentState{
		CurrentTerm: state.CurrentTerm,
		VotedFor:    state.VotedFor,
		Log:         make([]LogEntry, len(state.Log)),
	}
	copy(p.state.Log, state.Log)
	return nil
}

func (p *mockPersister) LoadState() (*PersistentState, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state, nil
}

func (p *mockPersister) SaveSnapshot(index uint64, term uint64, data []byte) error {
	return nil
}

func (p *mockPersister) LoadSnapshot() (uint64, uint64, []byte, error) {
	return 0, 0, nil, nil
}

func TestLeaderElection(t *testing.T) {
	transport := newMockTransport()
	applyCh1 := make(chan ApplyMsg, 10)
	applyCh2 := make(chan ApplyMsg, 10)
	applyCh3 := make(chan ApplyMsg, 10)

	// Create 3 nodes
	config1 := &Config{
		ID:                "node1",
		Peers:             []string{"node2", "node3"},
		ElectionTimeout:   50 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
	}
	config2 := &Config{
		ID:                "node2",
		Peers:             []string{"node1", "node3"},
		ElectionTimeout:   50 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
	}
	config3 := &Config{
		ID:                "node3",
		Peers:             []string{"node1", "node2"},
		ElectionTimeout:   50 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
	}

	node1, _ := NewNode(config1, transport, &mockPersister{}, applyCh1, nil)
	node2, _ := NewNode(config2, transport, &mockPersister{}, applyCh2, nil)
	node3, _ := NewNode(config3, transport, &mockPersister{}, applyCh3, nil)

	transport.AddNode("node1", node1)
	transport.AddNode("node2", node2)
	transport.AddNode("node3", node3)

	// Start all nodes
	node1.Start()
	node2.Start()
	node3.Start()

	defer func() {
		node1.Stop()
		node2.Stop()
		node3.Stop()
	}()

	// Wait for leader election
	time.Sleep(300 * time.Millisecond)

	// Count leaders
	leaderCount := 0
	var leaderID string
	for _, node := range []*Node{node1, node2, node3} {
		_, isLeader := node.GetState()
		if isLeader {
			leaderCount++
			leaderID = node.config.ID
		}
	}

	if leaderCount != 1 {
		t.Errorf("expected exactly 1 leader, got %d", leaderCount)
	}

	t.Logf("Leader elected: %s", leaderID)
}

func TestLogReplication(t *testing.T) {
	// Test direct log replication without timing issues
	// This tests the core AppendEntries logic
	transport := newMockTransport()
	applyCh := make(chan ApplyMsg, 10)

	// Single-node cluster for deterministic testing
	config := &Config{
		ID:                "node1",
		Peers:             []string{},
		ElectionTimeout:   50 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
		MaxLogEntriesPerRPC: 10,
	}

	node, _ := NewNode(config, transport, &mockPersister{}, applyCh, nil)
	transport.AddNode("node1", node)

	node.Start()
	defer node.Stop()

	// Wait for leader (single node always becomes leader)
	// Single node needs to: timeout -> become candidate -> vote for self -> win
	var isLeader bool
	for i := 0; i < 20; i++ {
		time.Sleep(50 * time.Millisecond)
		_, isLeader = node.GetState()
		if isLeader {
			break
		}
	}

	if !isLeader {
		t.Fatal("single node should be leader")
	}

	// Submit command - single node commits immediately
	cmd := []byte("test-command")
	index, term, err := node.Submit(cmd)
	if err != nil {
		t.Fatalf("failed to submit command: %v", err)
	}

	t.Logf("Submitted command at index=%d, term=%d", index, term)

	// With single node, it should commit immediately (no replication needed)
	select {
	case msg := <-applyCh:
		if string(msg.Command) == string(cmd) {
			t.Log("Command applied successfully")
		} else {
			t.Errorf("unexpected command: %s", msg.Command)
		}
	case <-time.After(time.Second):
		t.Error("command not applied within timeout")
	}
}

func TestMultiNodeReplication(t *testing.T) {
	// Test multi-node replication with controlled environment
	transport := newMockTransport()
	applyCh1 := make(chan ApplyMsg, 100)
	applyCh2 := make(chan ApplyMsg, 100)
	applyCh3 := make(chan ApplyMsg, 100)

	// Very long election timeout to prevent churn
	config1 := &Config{
		ID:                "node1",
		Peers:             []string{"node2", "node3"},
		ElectionTimeout:   5 * time.Second,
		HeartbeatInterval: 50 * time.Millisecond,
		MaxLogEntriesPerRPC: 10,
	}
	config2 := &Config{
		ID:                "node2",
		Peers:             []string{"node1", "node3"},
		ElectionTimeout:   5 * time.Second,
		HeartbeatInterval: 50 * time.Millisecond,
		MaxLogEntriesPerRPC: 10,
	}
	config3 := &Config{
		ID:                "node3",
		Peers:             []string{"node1", "node2"},
		ElectionTimeout:   5 * time.Second,
		HeartbeatInterval: 50 * time.Millisecond,
		MaxLogEntriesPerRPC: 10,
	}

	node1, _ := NewNode(config1, transport, &mockPersister{}, applyCh1, nil)
	node2, _ := NewNode(config2, transport, &mockPersister{}, applyCh2, nil)
	node3, _ := NewNode(config3, transport, &mockPersister{}, applyCh3, nil)

	transport.AddNode("node1", node1)
	transport.AddNode("node2", node2)
	transport.AddNode("node3", node3)

	// Start nodes and wait for election
	node1.Start()
	node2.Start()
	node3.Start()

	defer func() {
		node1.Stop()
		node2.Stop()
		node3.Stop()
	}()

	// Wait for leader
	nodes := []*Node{node1, node2, node3}
	var leader *Node
	for i := 0; i < 100; i++ {
		time.Sleep(100 * time.Millisecond)
		for _, n := range nodes {
			_, isLeader := n.GetState()
			if isLeader {
				leader = n
				break
			}
		}
		if leader != nil {
			break
		}
	}

	if leader == nil {
		t.Fatal("no leader elected")
	}

	t.Logf("Leader is %s", leader.config.ID)

	// Submit multiple commands rapidly to test replication
	submitted := 0
	for i := 0; i < 5; i++ {
		cmd := []byte(fmt.Sprintf("cmd-%d", i))
		idx, term, err := leader.Submit(cmd)
		if err != nil {
			t.Logf("Submit %d failed (leader may have changed): %v", i, err)
			break
		}
		t.Logf("Submitted cmd-%d at index=%d, term=%d", i, idx, term)
		submitted++
	}

	if submitted == 0 {
		t.Fatal("no commands were submitted")
	}

	// Wait for commands to replicate and commit
	time.Sleep(2 * time.Second)

	// Check that commands were applied on at least one node
	drainAndCount := func(ch chan ApplyMsg) int {
		count := 0
		for {
			select {
			case <-ch:
				count++
			default:
				return count
			}
		}
	}

	total := drainAndCount(applyCh1) + drainAndCount(applyCh2) + drainAndCount(applyCh3)
	if total == 0 {
		t.Error("no commands were applied")
	} else {
		t.Logf("Total commands applied across nodes: %d", total)
	}
}

func TestNetworkPartition(t *testing.T) {
	transport := newMockTransport()
	applyCh1 := make(chan ApplyMsg, 100)
	applyCh2 := make(chan ApplyMsg, 100)
	applyCh3 := make(chan ApplyMsg, 100)

	config1 := &Config{
		ID:                "node1",
		Peers:             []string{"node2", "node3"},
		ElectionTimeout:   50 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
		MaxLogEntriesPerRPC: 10,
	}
	config2 := &Config{
		ID:                "node2",
		Peers:             []string{"node1", "node3"},
		ElectionTimeout:   50 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
		MaxLogEntriesPerRPC: 10,
	}
	config3 := &Config{
		ID:                "node3",
		Peers:             []string{"node1", "node2"},
		ElectionTimeout:   50 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
		MaxLogEntriesPerRPC: 10,
	}

	node1, _ := NewNode(config1, transport, &mockPersister{}, applyCh1, nil)
	node2, _ := NewNode(config2, transport, &mockPersister{}, applyCh2, nil)
	node3, _ := NewNode(config3, transport, &mockPersister{}, applyCh3, nil)

	transport.AddNode("node1", node1)
	transport.AddNode("node2", node2)
	transport.AddNode("node3", node3)

	node1.Start()
	node2.Start()
	node3.Start()

	defer func() {
		node1.Stop()
		node2.Stop()
		node3.Stop()
	}()

	// Wait for initial leader election
	time.Sleep(300 * time.Millisecond)

	// Find the initial leader
	var initialLeader *Node
	for _, node := range []*Node{node1, node2, node3} {
		_, isLeader := node.GetState()
		if isLeader {
			initialLeader = node
			break
		}
	}

	if initialLeader == nil {
		t.Fatal("no initial leader elected")
	}

	t.Logf("Initial leader: %s", initialLeader.config.ID)

	// Partition the leader from the network
	transport.Partition(initialLeader.config.ID)
	t.Logf("Partitioned leader: %s", initialLeader.config.ID)

	// Wait for new leader election
	time.Sleep(500 * time.Millisecond)

	// Find the new leader
	var newLeader *Node
	for _, node := range []*Node{node1, node2, node3} {
		if node == initialLeader {
			continue
		}
		_, isLeader := node.GetState()
		if isLeader {
			newLeader = node
			break
		}
	}

	if newLeader == nil {
		t.Fatal("no new leader elected after partition")
	}

	t.Logf("New leader after partition: %s", newLeader.config.ID)

	// Verify old leader is no longer leader
	_, oldIsLeader := initialLeader.GetState()
	if oldIsLeader {
		t.Log("Old leader still thinks it's leader (expected until it hears from new term)")
	}

	// Heal the partition
	transport.Heal(initialLeader.config.ID)
	t.Log("Healed partition")

	// Wait for the old leader to step down
	time.Sleep(300 * time.Millisecond)

	// Verify only one leader exists
	leaderCount := 0
	for _, node := range []*Node{node1, node2, node3} {
		_, isLeader := node.GetState()
		if isLeader {
			leaderCount++
		}
	}

	if leaderCount != 1 {
		t.Errorf("expected 1 leader after healing, got %d", leaderCount)
	}
}

func TestRequestVoteTermCheck(t *testing.T) {
	transport := newMockTransport()
	applyCh := make(chan ApplyMsg, 10)

	config := &Config{
		ID:                "node1",
		Peers:             []string{},
		ElectionTimeout:   50 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
	}

	node, _ := NewNode(config, transport, &mockPersister{}, applyCh, nil)
	node.currentTerm = 5
	node.votedFor = ""

	// Request vote with lower term should be rejected
	args := &RequestVoteArgs{
		Term:         3,
		CandidateID:  "node2",
		LastLogIndex: 0,
		LastLogTerm:  0,
	}

	reply := node.HandleRequestVote(args)

	if reply.VoteGranted {
		t.Error("vote should not be granted for lower term")
	}
	if reply.Term != 5 {
		t.Errorf("expected term 5, got %d", reply.Term)
	}
}

func TestAppendEntriesTermCheck(t *testing.T) {
	transport := newMockTransport()
	applyCh := make(chan ApplyMsg, 10)

	config := &Config{
		ID:                "node1",
		Peers:             []string{},
		ElectionTimeout:   50 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
	}

	node, _ := NewNode(config, transport, &mockPersister{}, applyCh, nil)
	node.currentTerm = 5

	// AppendEntries with lower term should be rejected
	args := &AppendEntriesArgs{
		Term:         3,
		LeaderID:     "node2",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries:      []LogEntry{},
		LeaderCommit: 0,
	}

	reply := node.HandleAppendEntries(args)

	if reply.Success {
		t.Error("append entries should fail for lower term")
	}
	if reply.Term != 5 {
		t.Errorf("expected term 5, got %d", reply.Term)
	}
}

func TestLogConsistencyCheck(t *testing.T) {
	transport := newMockTransport()
	applyCh := make(chan ApplyMsg, 10)

	config := &Config{
		ID:                "node1",
		Peers:             []string{},
		ElectionTimeout:   50 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
	}

	node, _ := NewNode(config, transport, &mockPersister{}, applyCh, nil)
	node.currentTerm = 3
	node.log = []LogEntry{
		{Index: 0, Term: 0},
		{Index: 1, Term: 1},
		{Index: 2, Term: 2},
	}

	// AppendEntries with mismatched prevLogTerm should fail
	args := &AppendEntriesArgs{
		Term:         3,
		LeaderID:     "node2",
		PrevLogIndex: 2,
		PrevLogTerm:  1, // Wrong term (should be 2)
		Entries: []LogEntry{
			{Index: 3, Term: 3, Command: []byte("cmd")},
		},
		LeaderCommit: 0,
	}

	reply := node.HandleAppendEntries(args)

	if reply.Success {
		t.Error("append entries should fail for mismatched prevLogTerm")
	}
	if reply.ConflictTerm != 2 {
		t.Errorf("expected conflict term 2, got %d", reply.ConflictTerm)
	}
}

func TestCommitIndexAdvance(t *testing.T) {
	transport := newMockTransport()
	applyCh := make(chan ApplyMsg, 10)

	config := &Config{
		ID:                "node1",
		Peers:             []string{},
		ElectionTimeout:   50 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
	}

	node, _ := NewNode(config, transport, &mockPersister{}, applyCh, nil)
	node.currentTerm = 1
	node.log = []LogEntry{
		{Index: 0, Term: 0},
		{Index: 1, Term: 1, Command: []byte("cmd1")},
		{Index: 2, Term: 1, Command: []byte("cmd2")},
	}

	// AppendEntries with higher leaderCommit should advance commitIndex
	args := &AppendEntriesArgs{
		Term:         1,
		LeaderID:     "leader",
		PrevLogIndex: 2,
		PrevLogTerm:  1,
		Entries:      []LogEntry{},
		LeaderCommit: 2,
	}

	reply := node.HandleAppendEntries(args)

	if !reply.Success {
		t.Error("append entries should succeed")
	}

	// Check that commitIndex was updated
	node.mu.RLock()
	commitIndex := node.commitIndex
	node.mu.RUnlock()

	if commitIndex != 2 {
		t.Errorf("expected commitIndex 2, got %d", commitIndex)
	}
}
