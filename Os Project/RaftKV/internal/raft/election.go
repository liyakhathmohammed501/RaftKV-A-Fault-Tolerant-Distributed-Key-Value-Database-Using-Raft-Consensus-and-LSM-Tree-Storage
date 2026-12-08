package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const requestVoteTimeout = 300 * time.Millisecond

type Peer struct {
	ID      string
	Address string
}

type RequestVoteArgs struct {
	Term         int
	CandidateID  string
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
	ResponderID string
}

type persistentElectionState struct {
	CurrentTerm int        `json:"current_term"`
	VotedFor    string     `json:"voted_for"`
	Log         []LogEntry `json:"log"`
	CommitIndex int        `json:"commit_index"`
}

type voteResult struct {
	peerID string
	reply  RequestVoteReply
	err    error
}

func OpenNode(id, statePath string, peers []Peer) (*Node, error) {
	if id == "" {
		return nil, errors.New("node ID cannot be empty")
	}
	if statePath == "" {
		return nil, errors.New("persistent state path cannot be empty")
	}

	seenPeers := make(map[string]struct{}, len(peers))
	seenAddresses := make(map[string]struct{}, len(peers))
	for _, peer := range peers {
		if peer.ID == "" || peer.Address == "" || peer.ID == id {
			return nil, fmt.Errorf("invalid peer configuration for node %q", id)
		}
		if _, exists := seenPeers[peer.ID]; exists {
			return nil, fmt.Errorf("duplicate peer ID %q", peer.ID)
		}
		seenPeers[peer.ID] = struct{}{}
		if _, exists := seenAddresses[peer.Address]; exists {
			return nil, fmt.Errorf("duplicate peer address %q", peer.Address)
		}
		seenAddresses[peer.Address] = struct{}{}
	}

	node := NewNode(id)
	node.statePath = statePath
	node.peers = append([]Peer(nil), peers...)
	for _, peer := range peers {
		node.peerLocks[peer.ID] = &sync.Mutex{}
	}

	data, err := os.ReadFile(statePath)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("read persistent Raft state: %w", err)
		}
		if err := node.persistLocked(); err != nil {
			return nil, fmt.Errorf("initialize persistent Raft state: %w", err)
		}
		return node, nil
	}

	var state persistentElectionState
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, fmt.Errorf("decode persistent Raft state: %w", err)
	}
	if state.CurrentTerm < 0 {
		return nil, errors.New("persistent Raft term cannot be negative")
	}
	if state.CommitIndex < 0 || state.CommitIndex > len(state.Log) {
		return nil, errors.New("persistent commit index is outside the log")
	}
	if err := validateRaftLog(state.Log); err != nil {
		return nil, fmt.Errorf("invalid persistent Raft log: %w", err)
	}
	node.CurrentTerm = state.CurrentTerm
	node.VotedFor = state.VotedFor
	node.Log = append([]LogEntry(nil), state.Log...)
	node.CommitIndex = state.CommitIndex
	return node, nil
}

func (n *Node) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	if args == nil || reply == nil {
		return errors.New("RequestVote arguments and reply are required")
	}

	n.mu.Lock()
	if !n.isMember(args.CandidateID) || args.Term < 0 || args.LastLogIndex < 0 || args.LastLogTerm < 0 {
		reply.Term = n.CurrentTerm
		reply.ResponderID = n.ID
		n.mu.Unlock()
		return nil
	}

	oldTerm := n.CurrentTerm
	oldVote := n.VotedFor
	oldState := n.State
	oldLeader := n.LeaderID
	termChanged := args.Term > n.CurrentTerm
	if termChanged {
		n.CurrentTerm = args.Term
		n.VotedFor = ""
		n.State = Follower
		n.LeaderID = ""
	}

	lastIndex, lastTerm := lastLog(n.Log)
	logIsCurrent := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIndex)
	granted := args.Term >= n.CurrentTerm &&
		(n.VotedFor == "" || n.VotedFor == args.CandidateID) &&
		logIsCurrent
	if granted {
		n.State = Follower
		n.VotedFor = args.CandidateID
		n.LeaderID = ""
	}

	if termChanged || granted && oldVote != n.VotedFor {
		if err := n.persistLocked(); err != nil {
			n.CurrentTerm = oldTerm
			n.VotedFor = oldVote
			n.State = oldState
			n.LeaderID = oldLeader
			n.mu.Unlock()
			return fmt.Errorf("persist RequestVote state: %w", err)
		}
	}
	if termChanged || granted {
		n.clearLeaderProgressLocked()
	}

	reply.Term = n.CurrentTerm
	reply.VoteGranted = granted
	reply.ResponderID = n.ID
	n.mu.Unlock()

	if termChanged || granted {
		n.ResetElectionTimeout()
	}
	return nil
}

func (n *Node) StartElection() error {
	n.mu.Lock()
	if n.ID == "" {
		n.mu.Unlock()
		return errors.New("node ID cannot be empty")
	}
	if n.State == Leader {
		n.mu.Unlock()
		return nil
	}

	oldTerm := n.CurrentTerm
	oldVote := n.VotedFor
	oldState := n.State
	oldLeader := n.LeaderID
	n.CurrentTerm++
	n.State = Candidate
	n.VotedFor = n.ID
	n.LeaderID = ""
	n.clearLeaderProgressLocked()
	term := n.CurrentTerm
	lastIndex, lastTerm := lastLog(n.Log)
	peers := append([]Peer(nil), n.peers...)
	if err := n.persistLocked(); err != nil {
		n.CurrentTerm = oldTerm
		n.VotedFor = oldVote
		n.State = oldState
		n.LeaderID = oldLeader
		n.mu.Unlock()
		return fmt.Errorf("persist election state: %w", err)
	}
	n.mu.Unlock()

	votes := 1
	majority := (len(peers)+1)/2 + 1
	if votes >= majority {
		return n.becomeLeader(term)
	}

	args := RequestVoteArgs{
		Term:         term,
		CandidateID:  n.ID,
		LastLogIndex: lastIndex,
		LastLogTerm:  lastTerm,
	}
	results := make(chan voteResult, len(peers))
	for _, peer := range peers {
		go func(peer Peer) {
			reply, err := sendRequestVote(peer, args)
			results <- voteResult{peerID: peer.ID, reply: reply, err: err}
		}(peer)
	}

	for received := 0; received < len(peers); received++ {
		result := <-results
		if result.err != nil {
			continue
		}
		if result.reply.ResponderID != result.peerID {
			continue
		}
		if result.reply.Term > term {
			if err := n.observeHigherTerm(result.reply.Term); err != nil {
				return err
			}
			return nil
		}
		if result.reply.Term != term || !result.reply.VoteGranted {
			continue
		}

		n.mu.Lock()
		if n.CurrentTerm != term || n.State != Candidate {
			n.mu.Unlock()
			return nil
		}
		votes++
		won := votes >= majority
		n.mu.Unlock()
		if won {
			return n.becomeLeader(term)
		}
	}
	return nil
}

func (n *Node) RunElectionLoop(ctx context.Context, minTimeout, maxTimeout time.Duration) error {
	if ctx == nil {
		return errors.New("election context cannot be nil")
	}
	if minTimeout <= 0 || maxTimeout < minTimeout {
		return errors.New("invalid election timeout range")
	}

	timer := time.NewTimer(randomTimeout(minTimeout, maxTimeout))
	defer timer.Stop()
	timerChannel := timer.C

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-n.electionReset:
			resetTimer(timer, randomTimeout(minTimeout, maxTimeout))
			timerChannel = timer.C
		case <-timerChannel:
			n.mu.RLock()
			isLeader := n.State == Leader
			n.mu.RUnlock()
			if !isLeader {
				if err := n.StartElection(); err != nil {
					return err
				}
			}

			n.mu.RLock()
			isLeader = n.State == Leader
			n.mu.RUnlock()
			if isLeader {
				timer.Stop()
				timerChannel = nil
			} else {
				resetTimer(timer, randomTimeout(minTimeout, maxTimeout))
				timerChannel = timer.C
			}
		}
	}
}

func (n *Node) ResetElectionTimeout() {
	select {
	case n.electionReset <- struct{}{}:
	default:
	}
}

func (n *Node) ServeRPC(listener net.Listener) error {
	if listener == nil {
		return errors.New("RPC listener cannot be nil")
	}
	server := rpc.NewServer()
	if err := server.RegisterName("Raft", n); err != nil {
		return fmt.Errorf("register Raft RPC service: %w", err)
	}
	var connectionsMu sync.Mutex
	connections := make(map[net.Conn]struct{})
	var handlers sync.WaitGroup
	for {
		connection, err := listener.Accept()
		if err != nil {
			connectionsMu.Lock()
			for active := range connections {
				_ = active.Close()
			}
			connectionsMu.Unlock()
			handlers.Wait()
			return fmt.Errorf("accept Raft RPC connection: %w", err)
		}
		connectionsMu.Lock()
		connections[connection] = struct{}{}
		connectionsMu.Unlock()
		handlers.Add(1)
		go func(connection net.Conn) {
			defer handlers.Done()
			server.ServeConn(connection)
			_ = connection.Close()
			connectionsMu.Lock()
			delete(connections, connection)
			connectionsMu.Unlock()
		}(connection)
	}
}

func (n *Node) becomeLeader(term int) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.CurrentTerm == term && n.State == Candidate {
		entry := LogEntry{
			Term:    term,
			Index:   len(n.Log) + 1,
			Command: CommandNoop,
		}
		oldLog := append([]LogEntry(nil), n.Log...)
		n.Log = append(n.Log, entry)
		if err := n.persistLocked(); err != nil {
			n.Log = oldLog
			return fmt.Errorf("persist leader no-op entry: %w", err)
		}
		n.State = Leader
		n.LeaderID = n.ID
		n.initializeLeaderProgressLocked()
	}
	return nil
}

func (n *Node) isMember(id string) bool {
	if id == "" {
		return false
	}
	if id == n.ID {
		return true
	}
	for _, peer := range n.peers {
		if peer.ID == id {
			return true
		}
	}
	return false
}

func (n *Node) observeHigherTerm(term int) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if term <= n.CurrentTerm {
		return nil
	}
	oldTerm := n.CurrentTerm
	oldVote := n.VotedFor
	oldState := n.State
	oldLeader := n.LeaderID
	n.CurrentTerm = term
	n.VotedFor = ""
	n.State = Follower
	n.LeaderID = ""
	if err := n.persistLocked(); err != nil {
		n.CurrentTerm = oldTerm
		n.VotedFor = oldVote
		n.State = oldState
		n.LeaderID = oldLeader
		return fmt.Errorf("persist higher Raft term: %w", err)
	}
	n.clearLeaderProgressLocked()
	n.ResetElectionTimeout()
	return nil
}

func (n *Node) persistLocked() error {
	if n.statePath == "" {
		return nil
	}
	data, err := json.Marshal(persistentElectionState{
		CurrentTerm: n.CurrentTerm,
		VotedFor:    n.VotedFor,
		Log:         n.Log,
		CommitIndex: n.CommitIndex,
	})
	if err != nil {
		return fmt.Errorf("encode persistent Raft state: %w", err)
	}
	dir := filepath.Dir(n.statePath)
	temp, err := os.CreateTemp(dir, filepath.Base(n.statePath)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create persistent Raft state temporary file: %w", err)
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)

	if err := writeElectionFile(temp, data); err != nil {
		_ = temp.Close()
		return fmt.Errorf("write persistent Raft state: %w", err)
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return fmt.Errorf("sync persistent Raft state: %w", err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("close persistent Raft state: %w", err)
	}
	if err := os.Rename(tempPath, n.statePath); err != nil {
		return fmt.Errorf("publish persistent Raft state: %w", err)
	}
	return nil
}

func lastLog(log []LogEntry) (int, int) {
	lastIndex, lastTerm := 0, 0
	for _, entry := range log {
		if entry.Index > lastIndex {
			lastIndex, lastTerm = entry.Index, entry.Term
		}
	}
	return lastIndex, lastTerm
}

func sendRequestVote(peer Peer, args RequestVoteArgs) (RequestVoteReply, error) {
	connection, err := net.DialTimeout("tcp", peer.Address, requestVoteTimeout)
	if err != nil {
		return RequestVoteReply{}, err
	}
	defer connection.Close()

	if err := connection.SetDeadline(time.Now().Add(requestVoteTimeout)); err != nil {
		return RequestVoteReply{}, err
	}
	client := rpc.NewClient(connection)
	defer client.Close()

	var reply RequestVoteReply
	if err := client.Call("Raft.RequestVote", &args, &reply); err != nil {
		return RequestVoteReply{}, err
	}
	return reply, nil
}

func randomTimeout(minTimeout, maxTimeout time.Duration) time.Duration {
	if minTimeout == maxTimeout {
		return minTimeout
	}
	return minTimeout + time.Duration(rand.Int63n(int64(maxTimeout-minTimeout)+1))
}

func resetTimer(timer *time.Timer, duration time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(duration)
}

func writeElectionFile(file *os.File, data []byte) error {
	for len(data) > 0 {
		n, err := file.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return errors.New("short write while persisting Raft state")
		}
		data = data[n:]
	}
	return nil
}
