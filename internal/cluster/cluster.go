// Package cluster manages cluster membership changes.
package cluster

import (
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
)

var (
	ErrNodeExists    = errors.New("cluster: node already exists")
	ErrNodeNotFound  = errors.New("cluster: node not found")
	ErrMinClusterSize = errors.New("cluster: cannot reduce cluster below minimum size")
)

// NodeInfo represents information about a cluster node.
type NodeInfo struct {
	ID       string `json:"id"`
	RaftAddr string `json:"raft_addr"` // Address for Raft RPCs
	APIAddr  string `json:"api_addr"`  // Address for client API
	IsVoter  bool   `json:"is_voter"`  // Whether this node participates in elections
}

// ConfigChange represents a cluster configuration change.
type ConfigChange struct {
	Type   ConfigChangeType `json:"type"`
	NodeID string           `json:"node_id"`
	Node   *NodeInfo        `json:"node,omitempty"`
}

// ConfigChangeType represents the type of configuration change.
type ConfigChangeType string

const (
	ConfigAddNode    ConfigChangeType = "add_node"
	ConfigRemoveNode ConfigChangeType = "remove_node"
	ConfigAddVoter   ConfigChangeType = "add_voter"
	ConfigRemoveVoter ConfigChangeType = "remove_voter"
)

// Manager handles cluster membership.
type Manager struct {
	mu     sync.RWMutex
	nodes  map[string]*NodeInfo
	logger *slog.Logger

	// Callback when configuration changes
	onConfigChange func(*NodeInfo, bool) // node, added
}

// New creates a new cluster manager.
func New(logger *slog.Logger) *Manager {
	if logger == nil {
		logger = slog.Default()
	}

	return &Manager{
		nodes:  make(map[string]*NodeInfo),
		logger: logger.With("component", "cluster"),
	}
}

// SetOnConfigChange sets the callback for configuration changes.
func (m *Manager) SetOnConfigChange(fn func(*NodeInfo, bool)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onConfigChange = fn
}

// AddNode adds a node to the cluster.
func (m *Manager) AddNode(node *NodeInfo) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.nodes[node.ID]; exists {
		return ErrNodeExists
	}

	m.nodes[node.ID] = node
	m.logger.Info("node added", "id", node.ID, "raft_addr", node.RaftAddr)

	if m.onConfigChange != nil {
		go m.onConfigChange(node, true)
	}

	return nil
}

// RemoveNode removes a node from the cluster.
func (m *Manager) RemoveNode(nodeID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	node, exists := m.nodes[nodeID]
	if !exists {
		return ErrNodeNotFound
	}

	// Ensure we maintain quorum
	voterCount := 0
	for _, n := range m.nodes {
		if n.IsVoter {
			voterCount++
		}
	}

	if node.IsVoter && voterCount <= 3 {
		return ErrMinClusterSize
	}

	delete(m.nodes, nodeID)
	m.logger.Info("node removed", "id", nodeID)

	if m.onConfigChange != nil {
		go m.onConfigChange(node, false)
	}

	return nil
}

// GetNode returns information about a node.
func (m *Manager) GetNode(nodeID string) (*NodeInfo, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	node, exists := m.nodes[nodeID]
	if !exists {
		return nil, ErrNodeNotFound
	}

	// Return a copy
	nodeCopy := *node
	return &nodeCopy, nil
}

// GetNodes returns all nodes in the cluster.
func (m *Manager) GetNodes() []*NodeInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	nodes := make([]*NodeInfo, 0, len(m.nodes))
	for _, node := range m.nodes {
		nodeCopy := *node
		nodes = append(nodes, &nodeCopy)
	}
	return nodes
}

// GetVoters returns all voting nodes.
func (m *Manager) GetVoters() []*NodeInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	voters := make([]*NodeInfo, 0)
	for _, node := range m.nodes {
		if node.IsVoter {
			nodeCopy := *node
			voters = append(voters, &nodeCopy)
		}
	}
	return voters
}

// GetPeerAddresses returns a map of peer IDs to their Raft addresses.
// Excludes the node with the given ID.
func (m *Manager) GetPeerAddresses(excludeID string) map[string]string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	peers := make(map[string]string)
	for id, node := range m.nodes {
		if id != excludeID && node.IsVoter {
			peers[id] = node.RaftAddr
		}
	}
	return peers
}

// GetPeerIDs returns a list of peer node IDs.
// Excludes the node with the given ID.
func (m *Manager) GetPeerIDs(excludeID string) []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	peers := make([]string, 0)
	for id, node := range m.nodes {
		if id != excludeID && node.IsVoter {
			peers = append(peers, id)
		}
	}
	return peers
}

// Snapshot returns a serialized snapshot of the cluster configuration.
func (m *Manager) Snapshot() ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return json.Marshal(m.nodes)
}

// Restore restores cluster configuration from a snapshot.
func (m *Manager) Restore(data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	var nodes map[string]*NodeInfo
	if err := json.Unmarshal(data, &nodes); err != nil {
		return err
	}

	m.nodes = nodes
	m.logger.Info("cluster configuration restored", "node_count", len(nodes))
	return nil
}

// EncodeConfigChange encodes a configuration change as JSON.
func EncodeConfigChange(change *ConfigChange) ([]byte, error) {
	return json.Marshal(change)
}

// DecodeConfigChange decodes a configuration change from JSON.
func DecodeConfigChange(data []byte) (*ConfigChange, error) {
	var change ConfigChange
	if err := json.Unmarshal(data, &change); err != nil {
		return nil, err
	}
	return &change, nil
}
