package tests

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"testing"
	"time"

	"raftkv/internal/raft"
	"raftkv/internal/storage"
)

func TestRequestVoteChecksLogFreshnessAndPersistsVote(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "node.json")
	node, err := raft.OpenNode("follower", statePath, []raft.Peer{
		{ID: "candidate", Address: "127.0.0.1:10"},
		{ID: "stale-candidate", Address: "127.0.0.1:11"},
		{ID: "another-candidate", Address: "127.0.0.1:12"},
	})
	if err != nil {
		t.Fatal(err)
	}
	node.Log = []raft.LogEntry{{Term: 3, Index: 1, Command: raft.CommandPut, Key: "k", Value: "v"}}

	var reply raft.RequestVoteReply
	err = node.RequestVote(&raft.RequestVoteArgs{
		Term:         4,
		CandidateID:  "stale-candidate",
		LastLogIndex: 0,
		LastLogTerm:  3,
	}, &reply)
	if err != nil {
		t.Fatal(err)
	}
	if reply.VoteGranted || reply.Term != 4 {
		t.Fatalf("expected stale candidate to be denied in term 4, got %+v", reply)
	}

	err = node.RequestVote(&raft.RequestVoteArgs{
		Term:         4,
		CandidateID:  "candidate",
		LastLogIndex: 1,
		LastLogTerm:  3,
	}, &reply)
	if err != nil {
		t.Fatal(err)
	}
	if !reply.VoteGranted || reply.ResponderID != "follower" {
		t.Fatalf("expected fresh candidate to receive the vote, got %+v", reply)
	}

	err = node.RequestVote(&raft.RequestVoteArgs{
		Term:         4,
		CandidateID:  "another-candidate",
		LastLogIndex: 1,
		LastLogTerm:  3,
	}, &reply)
	if err != nil {
		t.Fatal(err)
	}
	if reply.VoteGranted {
		t.Fatal("expected node to vote for at most one candidate per term")
	}

	restarted, err := raft.OpenNode("follower", statePath, []raft.Peer{
		{ID: "candidate", Address: "127.0.0.1:10"},
		{ID: "stale-candidate", Address: "127.0.0.1:11"},
		{ID: "another-candidate", Address: "127.0.0.1:12"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if restarted.CurrentTerm != 4 || restarted.VotedFor != "candidate" {
		t.Fatalf("expected persisted term and vote, got term=%d vote=%q", restarted.CurrentTerm, restarted.VotedFor)
	}
	err = restarted.RequestVote(&raft.RequestVoteArgs{
		Term:        3,
		CandidateID: "candidate",
	}, &reply)
	if err != nil {
		t.Fatal(err)
	}
	if reply.VoteGranted || reply.Term != 4 {
		t.Fatalf("expected stale-term request to be denied, got %+v", reply)
	}
}

func TestElectionRequiresClusterMajority(t *testing.T) {
	_, address := openRaftRPCServer(t, "peer-1", raft.Peer{ID: "candidate", Address: "127.0.0.1:10"})
	peers := []raft.Peer{
		{ID: "peer-1", Address: address},
		{ID: "peer-2", Address: "127.0.0.1:0"},
		{ID: "peer-3", Address: "127.0.0.1:0"},
		{ID: "peer-4", Address: "127.0.0.1:0"},
	}
	peers[2].Address = "127.0.0.1:1"
	peers[3].Address = "127.0.0.1:2"

	candidate, err := raft.OpenNode("candidate", filepath.Join(t.TempDir(), "candidate.json"), peers)
	if err != nil {
		t.Fatal(err)
	}
	if err := candidate.StartElection(); err != nil {
		t.Fatal(err)
	}
	if candidate.State == raft.Leader {
		t.Fatal("two votes must not elect a leader in a five-node cluster")
	}
	if candidate.State != raft.Candidate || candidate.CurrentTerm != 1 {
		t.Fatalf("expected candidate in term 1, got state=%d term=%d", candidate.State, candidate.CurrentTerm)
	}
}

func TestElectionBecomesLeaderWithMajorityAndTimeout(t *testing.T) {
	_, firstAddress := openRaftRPCServer(t, "peer-1", raft.Peer{ID: "candidate", Address: "127.0.0.1:10"})
	_, secondAddress := openRaftRPCServer(t, "peer-2", raft.Peer{ID: "candidate", Address: "127.0.0.1:10"})
	candidate, err := raft.OpenNode("candidate", filepath.Join(t.TempDir(), "candidate.json"), []raft.Peer{
		{ID: "peer-1", Address: firstAddress},
		{ID: "peer-2", Address: secondAddress},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := candidate.StartElection(); err != nil {
		t.Fatal(err)
	}
	if candidate.State != raft.Leader || candidate.LeaderID != "candidate" {
		t.Fatalf("expected candidate to become leader with a majority, got state=%d leader=%q", candidate.State, candidate.LeaderID)
	}

	solo, err := raft.OpenNode("solo", filepath.Join(t.TempDir(), "solo.json"), nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- solo.RunElectionLoop(ctx, 10*time.Millisecond, 10*time.Millisecond)
	}()

	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if solo.State != raft.Leader {
		t.Fatal("single-node election did not start after its timeout")
	}
}

func TestAppendEntriesRepairsConflictsAndAppliesOnlyCommittedEntries(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "follower.json")
	follower, err := raft.OpenNode("follower", statePath, []raft.Peer{
		{ID: "leader", Address: "127.0.0.1:20"},
	})
	if err != nil {
		t.Fatal(err)
	}
	follower.Log = []raft.LogEntry{
		{Term: 1, Index: 1, Command: raft.CommandPut, Key: "base", Value: "committed"},
		{Term: 1, Index: 2, Command: raft.CommandPut, Key: "value", Value: "obsolete"},
		{Term: 2, Index: 3, Command: raft.CommandPut, Key: "pending", Value: "obsolete"},
	}
	stateMachine := storage.NewEngine()
	if err := follower.SetStateMachine(stateMachine); err != nil {
		t.Fatal(err)
	}

	var reply raft.AppendEntriesReply
	err = follower.AppendEntries(&raft.AppendEntriesArgs{
		Term:         2,
		LeaderID:     "leader",
		PrevLogIndex: 3,
		PrevLogTerm:  1,
	}, &reply)
	if err != nil {
		t.Fatal(err)
	}
	if reply.Success || reply.ConflictTerm != 2 || reply.ConflictIndex != 3 {
		t.Fatalf("expected log conflict at index 3, got %+v", reply)
	}

	err = follower.AppendEntries(&raft.AppendEntriesArgs{
		Term:         2,
		LeaderID:     "leader",
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries: []raft.LogEntry{
			{Term: 2, Index: 2, Command: raft.CommandPut, Key: "value", Value: "committed"},
			{Term: 2, Index: 3, Command: raft.CommandPut, Key: "pending", Value: "not committed"},
		},
		LeaderCommit: 2,
	}, &reply)
	if err != nil {
		t.Fatal(err)
	}
	if !reply.Success || reply.MatchIndex != 3 {
		t.Fatalf("expected append acknowledgement through index 3, got %+v", reply)
	}

	value, err := stateMachine.Get("value")
	if err != nil || value != "committed" {
		t.Fatalf("expected committed value in state machine, got %q, err=%v", value, err)
	}
	if _, err := stateMachine.Get("pending"); err == nil {
		t.Fatal("uncommitted entry was applied to the state machine")
	}
	if snapshot := follower.Snapshot(); snapshot.CommitIndex != 2 || snapshot.LastApplied != 2 {
		t.Fatalf("unexpected commit/application indexes: commit=%d applied=%d", snapshot.CommitIndex, snapshot.LastApplied)
	}

	restarted, err := raft.OpenNode("follower", statePath, []raft.Peer{
		{ID: "leader", Address: "127.0.0.1:20"},
	})
	if err != nil {
		t.Fatal(err)
	}
	restartedStateMachine := storage.NewEngine()
	if err := restarted.SetStateMachine(restartedStateMachine); err != nil {
		t.Fatal(err)
	}
	value, err = restartedStateMachine.Get("value")
	if err != nil || value != "committed" {
		t.Fatalf("restart did not apply committed entry: value=%q err=%v", value, err)
	}
	if _, err := restartedStateMachine.Get("pending"); err == nil {
		t.Fatal("restart applied an uncommitted entry")
	}
}

func TestCommittedEntriesRecoverIntoPersistentStorage(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "raft.json")
	walPath := filepath.Join(dir, "storage.wal")
	peers := []raft.Peer{{ID: "leader", Address: "127.0.0.1:20"}}
	follower, err := raft.OpenNode("follower", statePath, peers)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := storage.OpenEngine(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := follower.SetStateMachine(engine); err != nil {
		t.Fatal(err)
	}

	var reply raft.AppendEntriesReply
	err = follower.AppendEntries(&raft.AppendEntriesArgs{
		Term:     1,
		LeaderID: "leader",
		Entries: []raft.LogEntry{
			{Term: 1, Index: 1, Command: raft.CommandPut, Key: "recovered", Value: "value"},
		},
		LeaderCommit: 1,
	}, &reply)
	if err != nil || !reply.Success {
		t.Fatalf("append committed operation: reply=%+v err=%v", reply, err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}

	restartedEngine, err := storage.OpenEngine(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer restartedEngine.Close()
	restartedNode, err := raft.OpenNode("follower", statePath, peers)
	if err != nil {
		t.Fatal(err)
	}
	if err := restartedNode.SetStateMachine(restartedEngine); err != nil {
		t.Fatal(err)
	}
	value, err := restartedEngine.Get("recovered")
	if err != nil || value != "value" {
		t.Fatalf("committed operation was not recovered: value=%q err=%v", value, err)
	}
	if snapshot := restartedNode.Snapshot(); snapshot.CommitIndex != 1 || snapshot.LastApplied != 1 {
		t.Fatalf("unexpected recovered indexes: %+v", snapshot)
	}
}

func TestThreeNodeHeartbeatsFailoverAndReplication(t *testing.T) {
	cluster := startThreeNodeCluster(t)
	leaderIndex := waitForLeader(t, cluster.nodes, -1, 0, 8*time.Second)
	leader := cluster.nodes[leaderIndex]
	leaderStatus := leader.Snapshot()

	waitUntil(t, 3*time.Second, func() bool {
		for i, node := range cluster.nodes {
			if i == leaderIndex {
				continue
			}
			status := node.Snapshot()
			if status.State != raft.Follower || status.LeaderID != leaderStatus.ID {
				return false
			}
		}
		return true
	})

	time.Sleep(1050 * time.Millisecond)
	for i, node := range cluster.nodes {
		if i == leaderIndex {
			continue
		}
		status := node.Snapshot()
		if status.CurrentTerm != leaderStatus.CurrentTerm || status.LeaderID != leaderStatus.ID {
			t.Fatalf("heartbeat was not maintained by follower %q: %+v", status.ID, status)
		}
	}

	if _, err := leader.Propose(raft.CommandPut, "heartbeat-key", "replicated"); err != nil {
		t.Fatal(err)
	}
	for i, stateMachine := range cluster.stateMachines {
		if i == leaderIndex {
			continue
		}
		value, err := stateMachine.Get("heartbeat-key")
		if err != nil || value != "replicated" {
			t.Fatalf("follower %q did not apply committed entry: value=%q err=%v", cluster.nodes[i].ID, value, err)
		}
	}

	cluster.stop(leaderIndex)
	newLeaderIndex := waitForLeader(t, cluster.nodes, leaderIndex, leaderStatus.CurrentTerm, 8*time.Second)
	newLeader := cluster.nodes[newLeaderIndex]
	if newLeader.Snapshot().CurrentTerm <= leaderStatus.CurrentTerm {
		t.Fatal("replacement leader did not advance the term")
	}
	if _, err := newLeader.Propose(raft.CommandPut, "after-failover", "committed"); err != nil {
		t.Fatalf("post-failover proposal failed: %v; leader=%+v replication=%v", err, newLeader.Snapshot(), newLeader.LastReplicationError())
	}

	for i, stateMachine := range cluster.stateMachines {
		if i == leaderIndex {
			continue
		}
		value, err := stateMachine.Get("after-failover")
		if err != nil || value != "committed" {
			t.Fatalf("surviving node %q did not apply committed entry: value=%q err=%v", cluster.nodes[i].ID, value, err)
		}
	}
}

type raftTestCluster struct {
	test             *testing.T
	nodes            []*raft.Node
	stateMachines    []*storage.Engine
	listeners        []net.Listener
	cancelElections  []context.CancelFunc
	cancelReplicates []context.CancelFunc
	electionDone     []chan error
	replicationDone  []chan error
	rpcDone          []chan error
}

func startThreeNodeCluster(t *testing.T) *raftTestCluster {
	t.Helper()

	const nodeCount = 3
	cluster := &raftTestCluster{
		test:             t,
		nodes:            make([]*raft.Node, nodeCount),
		stateMachines:    make([]*storage.Engine, nodeCount),
		listeners:        make([]net.Listener, nodeCount),
		cancelElections:  make([]context.CancelFunc, nodeCount),
		cancelReplicates: make([]context.CancelFunc, nodeCount),
		electionDone:     make([]chan error, nodeCount),
		replicationDone:  make([]chan error, nodeCount),
		rpcDone:          make([]chan error, nodeCount),
	}
	ids := []string{"node-1", "node-2", "node-3"}
	addresses := make([]string, nodeCount)
	for i := range cluster.listeners {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		cluster.listeners[i] = listener
		addresses[i] = listener.Addr().String()
	}

	stateDir := t.TempDir()
	for i, id := range ids {
		peers := make([]raft.Peer, 0, nodeCount-1)
		for j, peerID := range ids {
			if i != j {
				peers = append(peers, raft.Peer{ID: peerID, Address: addresses[j]})
			}
		}
		node, err := raft.OpenNode(id, filepath.Join(stateDir, id+".json"), peers)
		if err != nil {
			t.Fatal(err)
		}
		cluster.nodes[i] = node
		cluster.stateMachines[i] = storage.NewEngine()
		if err := node.SetStateMachine(cluster.stateMachines[i]); err != nil {
			t.Fatal(err)
		}
	}

	for i, node := range cluster.nodes {
		cluster.rpcDone[i] = make(chan error, 1)
		go func(i int, node *raft.Node) {
			cluster.rpcDone[i] <- node.ServeRPC(cluster.listeners[i])
		}(i, node)

		electionContext, cancelElection := context.WithCancel(context.Background())
		cluster.cancelElections[i] = cancelElection
		cluster.electionDone[i] = make(chan error, 1)
		go func(i int, node *raft.Node) {
			cluster.electionDone[i] <- node.RunElectionLoop(electionContext, 600*time.Millisecond, 900*time.Millisecond)
		}(i, node)

		replicationContext, cancelReplication := context.WithCancel(context.Background())
		cluster.cancelReplicates[i] = cancelReplication
		cluster.replicationDone[i] = make(chan error, 1)
		go func(i int, node *raft.Node) {
			cluster.replicationDone[i] <- node.RunReplicationLoop(replicationContext, 25*time.Millisecond)
		}(i, node)
	}

	t.Cleanup(cluster.close)
	return cluster
}

func (c *raftTestCluster) stop(index int) {
	c.cancelElections[index]()
	c.cancelReplicates[index]()
	_ = c.listeners[index].Close()
}

func (c *raftTestCluster) close() {
	for i := range c.nodes {
		c.cancelElections[i]()
		c.cancelReplicates[i]()
		_ = c.listeners[i].Close()
	}
	for i := range c.nodes {
		if err := <-c.electionDone[i]; err != nil {
			c.test.Errorf("election loop stopped with error: %v", err)
		}
		if err := <-c.replicationDone[i]; err != nil {
			c.test.Errorf("replication loop stopped with error: %v", err)
		}
		if err := <-c.rpcDone[i]; err != nil && !errors.Is(err, net.ErrClosed) {
			c.test.Errorf("RPC server stopped with error: %v", err)
		}
	}
}

func waitForLeader(t *testing.T, nodes []*raft.Node, excluded int, termGreaterThan int, timeout time.Duration) int {
	t.Helper()
	var leaderIndex int = -1
	waitUntil(t, timeout, func() bool {
		for i, node := range nodes {
			if i == excluded {
				continue
			}
			status := node.Snapshot()
			if status.State == raft.Leader && status.CurrentTerm > termGreaterThan {
				leaderIndex = i
				return true
			}
		}
		return false
	})
	return leaderIndex
}

func waitUntil(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition was not met before timeout")
}

func openRaftRPCServer(t *testing.T, id string, peers ...raft.Peer) (*raft.Node, string) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	node, err := raft.OpenNode(id, filepath.Join(t.TempDir(), id+".json"), peers)
	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- node.ServeRPC(listener)
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		if err := <-done; err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("Raft RPC server stopped unexpectedly: %v", err)
		}
	})
	return node, listener.Addr().String()
}
