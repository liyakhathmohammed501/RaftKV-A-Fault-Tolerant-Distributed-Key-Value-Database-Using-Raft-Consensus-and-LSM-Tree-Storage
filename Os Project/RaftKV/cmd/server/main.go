package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"raftkv/internal/api"
	"raftkv/internal/raft"
	"raftkv/internal/storage"
)

type clusterConfig struct {
	Nodes []nodeConfig `json:"nodes"`
}

type nodeConfig struct {
	ID          string `json:"id"`
	Address     string `json:"address"`
	RaftAddress string `json:"raft_address"`
}

func main() {
	id := flag.String("id", "", "node ID from the cluster configuration")
	port := flag.Int("port", 0, "HTTP listen port (defaults to the configured port)")
	raftPort := flag.Int("raft-port", 0, "Raft RPC listen port (defaults to the configured port)")
	configPath := flag.String("config", "config/nodes.json", "cluster configuration file")
	dataRoot := flag.String("data-dir", "data", "directory for per-node persistent data")
	flag.Parse()

	if err := run(*id, *port, *raftPort, *configPath, *dataRoot); err != nil {
		log.Fatal(err)
	}
}

func run(id string, port, raftPort int, configPath, dataRoot string) error {
	if id == "" {
		return errors.New("node ID is required; pass -id")
	}
	if port < 0 || raftPort < 0 {
		return errors.New("ports cannot be negative")
	}
	config, err := readClusterConfig(configPath)
	if err != nil {
		return err
	}
	self, peers, httpAddresses, err := config.forNode(id)
	if err != nil {
		return err
	}
	if port == 0 {
		port, err = addressPort(self.Address)
		if err != nil {
			return fmt.Errorf("read HTTP port for node %q: %w", id, err)
		}
	}
	if raftPort == 0 {
		raftPort, err = addressPort(self.RaftAddress)
		if err != nil {
			return fmt.Errorf("read Raft port for node %q: %w", id, err)
		}
	}
	if err := validPort(port); err != nil {
		return fmt.Errorf("HTTP port: %w", err)
	}
	if err := validPort(raftPort); err != nil {
		return fmt.Errorf("Raft port: %w", err)
	}
	selfAddress, err := replaceAddressPort(self.Address, port)
	if err != nil {
		return fmt.Errorf("configure HTTP address for node %q: %w", id, err)
	}
	httpAddresses[id] = selfAddress

	nodeDataDir := filepath.Join(dataRoot, id)
	if err := os.MkdirAll(nodeDataDir, 0700); err != nil {
		return fmt.Errorf("create node data directory: %w", err)
	}
	engine, err := storage.OpenEngine(filepath.Join(nodeDataDir, "storage.wal"))
	if err != nil {
		return fmt.Errorf("open storage engine: %w", err)
	}
	defer func() {
		if err := engine.Close(); err != nil {
			log.Printf("close storage engine: %v", err)
		}
	}()

	node, err := raft.OpenNode(id, filepath.Join(nodeDataDir, "raft.json"), peers)
	if err != nil {
		return fmt.Errorf("open Raft node: %w", err)
	}
	if err := node.SetStateMachine(engine); err != nil {
		return fmt.Errorf("recover committed Raft entries: %w", err)
	}
	handler, err := api.NewHandler(node, engine, httpAddresses)
	if err != nil {
		return fmt.Errorf("configure HTTP API: %w", err)
	}

	rpcListener, err := net.Listen("tcp", net.JoinHostPort("", strconv.Itoa(raftPort)))
	if err != nil {
		return fmt.Errorf("listen for Raft RPC on port %d: %w", raftPort, err)
	}
	httpListener, err := net.Listen("tcp", net.JoinHostPort("", strconv.Itoa(port)))
	if err != nil {
		_ = rpcListener.Close()
		return fmt.Errorf("listen for HTTP on port %d: %w", port, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	electionCtx, cancelElection := context.WithCancel(ctx)
	defer cancelElection()
	replicationCtx, cancelReplication := context.WithCancel(ctx)
	defer cancelReplication()

	electionDone := make(chan error, 1)
	go func() {
		electionDone <- node.RunElectionLoop(electionCtx, 600*time.Millisecond, 900*time.Millisecond)
	}()
	replicationDone := make(chan error, 1)
	go func() {
		replicationDone <- node.RunReplicationLoop(replicationCtx, 50*time.Millisecond)
	}()
	rpcDone := make(chan error, 1)
	go func() {
		rpcDone <- node.ServeRPC(rpcListener)
	}()

	server := &http.Server{
		Handler:           handler.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	httpDone := make(chan error, 1)
	go func() {
		httpDone <- server.Serve(httpListener)
	}()

	go logNodeState(ctx, node)
	log.Printf("RaftKV node %s serving HTTP on %s and Raft RPC on %s", id, httpListener.Addr(), rpcListener.Addr())

	var runErr error
	electionFinished := false
	replicationFinished := false
	rpcFinished := false
	select {
	case <-ctx.Done():
	case err := <-electionDone:
		electionFinished = true
		if err == nil {
			runErr = errors.New("Raft election loop stopped unexpectedly")
		} else {
			runErr = fmt.Errorf("Raft election loop stopped: %w", err)
		}
	case err := <-replicationDone:
		replicationFinished = true
		if err == nil {
			runErr = errors.New("Raft replication loop stopped unexpectedly")
		} else {
			runErr = fmt.Errorf("Raft replication loop stopped: %w", err)
		}
	case err := <-rpcDone:
		rpcFinished = true
		if !errors.Is(err, net.ErrClosed) {
			runErr = fmt.Errorf("Raft RPC server stopped: %w", err)
		}
	case err := <-httpDone:
		if !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			runErr = fmt.Errorf("HTTP server stopped: %w", err)
		}
	}

	stop()
	cancelElection()
	cancelReplication()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()
	if err := server.Shutdown(shutdownCtx); err != nil {
		runErr = errors.Join(runErr, fmt.Errorf("shut down HTTP server: %w", err))
	}
	_ = rpcListener.Close()
	if !electionFinished {
		if err := <-electionDone; err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("stop election loop: %w", err))
		}
	}
	if !replicationFinished {
		if err := <-replicationDone; err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("stop replication loop: %w", err))
		}
	}
	if !rpcFinished {
		if err := <-rpcDone; err != nil && !errors.Is(err, net.ErrClosed) {
			runErr = errors.Join(runErr, fmt.Errorf("stop Raft RPC server: %w", err))
		}
	}
	return runErr
}

func readClusterConfig(path string) (clusterConfig, error) {
	file, err := os.Open(path)
	if err != nil {
		return clusterConfig{}, fmt.Errorf("open cluster configuration: %w", err)
	}
	defer file.Close()

	var config clusterConfig
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&config); err != nil {
		return clusterConfig{}, fmt.Errorf("decode cluster configuration: %w", err)
	}
	if len(config.Nodes) == 0 {
		return clusterConfig{}, errors.New("cluster configuration must contain at least one node")
	}
	return config, nil
}

func (c clusterConfig) forNode(id string) (nodeConfig, []raft.Peer, map[string]string, error) {
	byID := make(map[string]nodeConfig, len(c.Nodes))
	addresses := make(map[string]string, len(c.Nodes))
	for _, node := range c.Nodes {
		if node.ID == "" || node.Address == "" || node.RaftAddress == "" {
			return nodeConfig{}, nil, nil, errors.New("each configured node needs id, address, and raft_address")
		}
		if _, exists := byID[node.ID]; exists {
			return nodeConfig{}, nil, nil, fmt.Errorf("duplicate node ID %q", node.ID)
		}
		if _, err := addressPort(node.Address); err != nil {
			return nodeConfig{}, nil, nil, fmt.Errorf("invalid HTTP address for node %q: %w", node.ID, err)
		}
		if _, err := addressPort(node.RaftAddress); err != nil {
			return nodeConfig{}, nil, nil, fmt.Errorf("invalid Raft address for node %q: %w", node.ID, err)
		}
		byID[node.ID] = node
		addresses[node.ID] = node.Address
	}
	self, ok := byID[id]
	if !ok {
		return nodeConfig{}, nil, nil, fmt.Errorf("node ID %q is not in the cluster configuration", id)
	}

	peers := make([]raft.Peer, 0, len(c.Nodes)-1)
	for _, node := range c.Nodes {
		if node.ID != id {
			peers = append(peers, raft.Peer{ID: node.ID, Address: node.RaftAddress})
		}
	}
	return self, peers, addresses, nil
}

func addressPort(address string) (int, error) {
	parsed, err := url.Parse(address)
	if err == nil && parsed.Host != "" {
		address = parsed.Host
	}
	_, portText, err := net.SplitHostPort(address)
	if err != nil {
		return 0, err
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		return 0, fmt.Errorf("invalid port %q: %w", portText, err)
	}
	return port, validPort(port)
}

func replaceAddressPort(address string, port int) (string, error) {
	parsed, err := url.Parse(address)
	if err == nil && parsed.Host != "" {
		parsed.Host = net.JoinHostPort(parsed.Hostname(), strconv.Itoa(port))
		return parsed.String(), nil
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return "", err
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), nil
}

func validPort(port int) error {
	if port < 1 || port > 65535 {
		return fmt.Errorf("%d is outside the valid range 1-65535", port)
	}
	return nil
}

func logNodeState(ctx context.Context, node *raft.Node) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	lastTerm, lastState, lastLeader := -1, raft.State(-1), ""
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			snapshot := node.Snapshot()
			if snapshot.CurrentTerm != lastTerm || snapshot.State != lastState || snapshot.LeaderID != lastLeader {
				log.Printf("node %s: %s term=%d leader=%s", snapshot.ID, stateName(snapshot.State), snapshot.CurrentTerm, snapshot.LeaderID)
				lastTerm, lastState, lastLeader = snapshot.CurrentTerm, snapshot.State, snapshot.LeaderID
			}
		}
	}
}

func stateName(state raft.State) string {
	switch state {
	case raft.Follower:
		return "FOLLOWER"
	case raft.Candidate:
		return "CANDIDATE"
	case raft.Leader:
		return "LEADER"
	default:
		return "UNKNOWN"
	}
}
