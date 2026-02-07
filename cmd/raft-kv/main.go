// raft-kv is a distributed key-value store using Raft consensus.
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/openclaw/raft-kv/internal/api"
	"github.com/openclaw/raft-kv/internal/cluster"
	"github.com/openclaw/raft-kv/internal/raft"
	"github.com/openclaw/raft-kv/internal/store"
	"github.com/openclaw/raft-kv/internal/transport"
	"github.com/openclaw/raft-kv/internal/wal"
)

func main() {
	// Parse command line flags
	nodeID := flag.String("id", "", "Unique node ID (required)")
	raftAddr := flag.String("raft-addr", "127.0.0.1:7000", "Address for Raft RPC")
	apiAddr := flag.String("api-addr", "127.0.0.1:8000", "Address for client API")
	dataDir := flag.String("data-dir", "./data", "Directory for persistent data")
	peers := flag.String("peers", "", "Comma-separated list of peer addresses (id=addr format)")
	logLevel := flag.String("log-level", "info", "Log level (debug, info, warn, error)")
	flag.Parse()

	if *nodeID == "" {
		fmt.Fprintln(os.Stderr, "Error: --id is required")
		flag.Usage()
		os.Exit(1)
	}

	// Setup logging
	var level slog.Level
	switch *logLevel {
	case "debug":
		level = slog.LevelDebug
	case "info":
		level = slog.LevelInfo
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: level,
	}))
	slog.SetDefault(logger)

	logger.Info("starting raft-kv",
		"node_id", *nodeID,
		"raft_addr", *raftAddr,
		"api_addr", *apiAddr,
		"data_dir", *dataDir)

	// Parse peers
	peerMap := make(map[string]string)
	peerIDs := make([]string, 0)
	if *peers != "" {
		for _, p := range strings.Split(*peers, ",") {
			parts := strings.SplitN(p, "=", 2)
			if len(parts) != 2 {
				logger.Error("invalid peer format", "peer", p)
				os.Exit(1)
			}
			id, addr := parts[0], parts[1]
			peerMap[id] = addr
			peerIDs = append(peerIDs, id)
		}
	}

	// Create data directory
	nodeDataDir := filepath.Join(*dataDir, *nodeID)
	if err := os.MkdirAll(nodeDataDir, 0755); err != nil {
		logger.Error("failed to create data directory", "error", err)
		os.Exit(1)
	}

	// Initialize cluster manager
	clusterMgr := cluster.New(logger)
	
	// Add self to cluster
	clusterMgr.AddNode(&cluster.NodeInfo{
		ID:       *nodeID,
		RaftAddr: *raftAddr,
		APIAddr:  *apiAddr,
		IsVoter:  true,
	})

	// Add peers to cluster
	for id, addr := range peerMap {
		clusterMgr.AddNode(&cluster.NodeInfo{
			ID:       id,
			RaftAddr: addr,
			IsVoter:  true,
		})
	}

	// Initialize WAL
	walInstance, err := wal.New(nodeDataDir, logger)
	if err != nil {
		logger.Error("failed to create WAL", "error", err)
		os.Exit(1)
	}

	// Initialize transport
	trans := transport.NewHTTPTransport(*raftAddr, peerMap, logger)

	// Create apply channel for state machine
	applyCh := make(chan raft.ApplyMsg, 100)

	// Initialize Raft configuration
	config := raft.DefaultConfig(*nodeID, peerIDs, nodeDataDir)

	// Create Raft node
	raftNode, err := raft.NewNode(config, trans, walInstance, applyCh, logger)
	if err != nil {
		logger.Error("failed to create Raft node", "error", err)
		os.Exit(1)
	}

	// Wire up transport to node
	trans.SetNode(raftNode)

	// Initialize KV store
	kvStore := store.New(logger)

	// Initialize API server
	apiServer := api.New(*apiAddr, raftNode, kvStore, applyCh, logger)

	// Handle cluster config changes
	clusterMgr.SetOnConfigChange(func(node *cluster.NodeInfo, added bool) {
		if added {
			trans.AddPeer(node.ID, node.RaftAddr)
		} else {
			trans.RemovePeer(node.ID)
		}
	})

	// Start transport
	if err := trans.Start(); err != nil {
		logger.Error("failed to start transport", "error", err)
		os.Exit(1)
	}

	// Start Raft
	if err := raftNode.Start(); err != nil {
		logger.Error("failed to start Raft", "error", err)
		os.Exit(1)
	}

	// Start API server
	if err := apiServer.Start(); err != nil {
		logger.Error("failed to start API server", "error", err)
		os.Exit(1)
	}

	logger.Info("raft-kv started successfully",
		"node_id", *nodeID,
		"api_url", fmt.Sprintf("http://%s", *apiAddr))

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh

	logger.Info("received shutdown signal", "signal", sig)

	// Graceful shutdown
	apiServer.Stop()
	raftNode.Stop()
	trans.Stop()
	walInstance.Close()

	logger.Info("raft-kv stopped")
}
