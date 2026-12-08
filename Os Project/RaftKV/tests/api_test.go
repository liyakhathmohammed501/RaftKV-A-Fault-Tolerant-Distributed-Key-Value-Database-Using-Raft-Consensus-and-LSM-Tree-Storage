package tests

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"raftkv/internal/api"
	"raftkv/internal/raft"
	"raftkv/internal/storage"
)

func TestAPIForwardsOperationsAndUsesReadBarrier(t *testing.T) {
	cluster := startThreeNodeCluster(t)
	leaderIndex := waitForLeader(t, cluster.nodes, -1, 0, 8*time.Second)
	leaderID := cluster.nodes[leaderIndex].Snapshot().ID
	waitUntil(t, 3*time.Second, func() bool {
		for i, node := range cluster.nodes {
			if i != leaderIndex && node.Snapshot().LeaderID != leaderID {
				return false
			}
		}
		return true
	})

	addresses := make(map[string]string, len(cluster.nodes))
	servers := make([]*httptest.Server, len(cluster.nodes))
	listeners := make([]net.Listener, len(cluster.nodes))
	for i, node := range cluster.nodes {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = listener
		addresses[node.ID] = "http://" + listener.Addr().String()
	}
	for i, node := range cluster.nodes {
		handler, err := api.NewHandler(node, cluster.stateMachines[i], addresses)
		if err != nil {
			t.Fatal(err)
		}
		servers[i] = httptest.NewUnstartedServer(handler.Routes())
		servers[i].Listener = listeners[i]
		servers[i].Start()
	}
	t.Cleanup(func() {
		for _, server := range servers {
			server.Close()
		}
	})

	followerIndex := (leaderIndex + 1) % len(cluster.nodes)
	putBody := bytes.NewBufferString(`{"value":"Liyakhath"}`)
	putRequest, err := http.NewRequest(http.MethodPut, servers[followerIndex].URL+"/kv/name", putBody)
	if err != nil {
		t.Fatal(err)
	}
	putRequest.Header.Set("Content-Type", "application/json")
	putResponse, err := http.DefaultClient.Do(putRequest)
	if err != nil {
		t.Fatal(err)
	}
	defer putResponse.Body.Close()
	if putResponse.StatusCode != http.StatusOK {
		t.Fatalf("PUT through follower returned %d", putResponse.StatusCode)
	}

	getResponse, err := http.Get(servers[followerIndex].URL + "/kv/name")
	if err != nil {
		t.Fatal(err)
	}
	defer getResponse.Body.Close()
	var got struct {
		Status string `json:"status"`
		Key    string `json:"key"`
		Value  string `json:"value"`
	}
	if err := json.NewDecoder(getResponse.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if getResponse.StatusCode != http.StatusOK || got.Status != "success" ||
		got.Key != "name" || got.Value != "Liyakhath" {
		t.Fatalf("GET through follower returned status %d and payload %+v", getResponse.StatusCode, got)
	}

	scanResponse, err := http.Get(servers[followerIndex].URL + "/scan")
	if err != nil {
		t.Fatal(err)
	}
	defer scanResponse.Body.Close()
	if scanResponse.StatusCode != http.StatusOK {
		t.Fatalf("SCAN through follower returned %d", scanResponse.StatusCode)
	}

	deleteRequest, err := http.NewRequest(http.MethodDelete, servers[followerIndex].URL+"/kv/name", nil)
	if err != nil {
		t.Fatal(err)
	}
	deleteResponse, err := http.DefaultClient.Do(deleteRequest)
	if err != nil {
		t.Fatal(err)
	}
	defer deleteResponse.Body.Close()
	if deleteResponse.StatusCode != http.StatusOK {
		t.Fatalf("DELETE through follower returned %d", deleteResponse.StatusCode)
	}

	missingResponse, err := http.Get(servers[followerIndex].URL + "/kv/name")
	if err != nil {
		t.Fatal(err)
	}
	defer missingResponse.Body.Close()
	if missingResponse.StatusCode != http.StatusNotFound {
		t.Fatalf("GET after DELETE returned %d, want %d", missingResponse.StatusCode, http.StatusNotFound)
	}
}

func TestSingleAvailableNodeCannotCommit(t *testing.T) {
	cluster := startThreeNodeCluster(t)
	leaderIndex := waitForLeader(t, cluster.nodes, -1, 0, 8*time.Second)
	for i := range cluster.nodes {
		if i != leaderIndex {
			cluster.stop(i)
		}
	}
	leader := cluster.nodes[leaderIndex]
	before := leader.Snapshot()
	if _, err := leader.Propose(raft.CommandPut, "isolated", "must-not-commit"); err == nil {
		t.Fatal("expected write without a majority to remain uncommitted")
	}
	after := leader.Snapshot()
	if after.CommitIndex != before.CommitIndex || after.LastApplied != before.LastApplied {
		t.Fatalf("isolated node advanced commit/application indexes: before=%+v after=%+v", before, after)
	}
	if _, err := cluster.stateMachines[leaderIndex].Get("isolated"); err == nil {
		t.Fatal("isolated node applied an uncommitted write")
	}
	handler, err := api.NewHandler(leader, cluster.stateMachines[leaderIndex], nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler.Routes())
	defer server.Close()
	response, err := http.Get(server.URL + "/kv/isolated")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("read without a quorum returned %d, want %d", response.StatusCode, http.StatusServiceUnavailable)
	}
}

func TestNewNodeStartsAsFollower(t *testing.T) {
	node := raft.NewNode("initial-follower")
	if snapshot := node.Snapshot(); snapshot.State != raft.Follower {
		t.Fatalf("new node state=%d, want follower", snapshot.State)
	}
}

func TestAPIRejectsUnavailableLeaderAndInvalidWrites(t *testing.T) {
	follower := raft.NewNode("follower")
	followerHandler, err := api.NewHandler(follower, storage.NewEngine(), nil)
	if err != nil {
		t.Fatal(err)
	}
	followerServer := httptest.NewServer(followerHandler.Routes())
	defer followerServer.Close()
	response, err := http.Get(followerServer.URL + "/kv/name")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("request without a known leader returned %d", response.StatusCode)
	}

	solo := raft.NewNode("solo")
	store := storage.NewEngine()
	if err := solo.SetStateMachine(store); err != nil {
		t.Fatal(err)
	}
	if err := solo.StartElection(); err != nil {
		t.Fatal(err)
	}
	soloHandler, err := api.NewHandler(solo, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	soloServer := httptest.NewServer(soloHandler.Routes())
	defer soloServer.Close()

	for _, body := range []string{`{}`, `{"value":"missing quote}`, `{"value":"one"}{"value":"two"}`} {
		request, err := http.NewRequest(http.MethodPut, soloServer.URL+"/kv/name", bytes.NewBufferString(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		reply, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		reply.Body.Close()
		if reply.StatusCode != http.StatusBadRequest {
			t.Fatalf("invalid PUT body %q returned %d", body, reply.StatusCode)
		}
	}

	request, err := http.NewRequest(http.MethodPut, soloServer.URL+"/kv/empty", bytes.NewBufferString(`{"value":""}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	reply, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	reply.Body.Close()
	if reply.StatusCode != http.StatusOK {
		t.Fatalf("empty string value returned %d", reply.StatusCode)
	}
}
