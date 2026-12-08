package raft

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"time"
)

const (
	CommandPut    = "PUT"
	CommandDelete = "DELETE"
	CommandNoop   = "NOOP"
)

type StateMachine interface {
	Put(key, value string) error
	Delete(key string) error
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     string
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term          int
	Success       bool
	ResponderID   string
	MatchIndex    int
	ConflictTerm  int
	ConflictIndex int
}

func (n *Node) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	if args == nil || reply == nil {
		return errors.New("AppendEntries arguments and reply are required")
	}

	n.mu.Lock()
	reply.Term = n.CurrentTerm
	reply.ResponderID = n.ID
	if !n.isMember(args.LeaderID) || args.Term < 0 ||
		args.PrevLogIndex < 0 || args.PrevLogTerm < 0 || args.LeaderCommit < 0 {
		n.mu.Unlock()
		return nil
	}
	if err := validateIncomingEntries(args); err != nil {
		n.mu.Unlock()
		return nil
	}
	if args.Term < n.CurrentTerm {
		n.mu.Unlock()
		return nil
	}

	oldTerm := n.CurrentTerm
	oldVote := n.VotedFor
	oldState := n.State
	oldLeader := n.LeaderID
	oldLog := append([]LogEntry(nil), n.Log...)
	oldCommit := n.CommitIndex
	termChanged := args.Term > n.CurrentTerm
	if termChanged {
		n.CurrentTerm = args.Term
		n.VotedFor = ""
	}
	n.State = Follower
	n.LeaderID = args.LeaderID

	fail := func(conflictTerm, conflictIndex int) error {
		if termChanged {
			if err := n.persistLocked(); err != nil {
				n.CurrentTerm = oldTerm
				n.VotedFor = oldVote
				n.State = oldState
				n.LeaderID = oldLeader
				n.Log = oldLog
				n.CommitIndex = oldCommit
				n.mu.Unlock()
				return fmt.Errorf("persist higher AppendEntries term: %w", err)
			}
		}
		n.clearLeaderProgressLocked()
		reply.Term = n.CurrentTerm
		reply.ConflictTerm = conflictTerm
		reply.ConflictIndex = conflictIndex
		n.mu.Unlock()
		n.ResetElectionTimeout()
		return nil
	}

	if args.PrevLogIndex > len(n.Log) {
		return fail(0, len(n.Log)+1)
	}
	if args.PrevLogIndex > 0 {
		localTerm := n.Log[args.PrevLogIndex-1].Term
		if localTerm != args.PrevLogTerm {
			firstIndex := args.PrevLogIndex
			for firstIndex > 1 && n.Log[firstIndex-2].Term == localTerm {
				firstIndex--
			}
			return fail(localTerm, firstIndex)
		}
	}
	if args.PrevLogIndex == 0 && args.PrevLogTerm != 0 {
		return fail(0, 1)
	}

	logChanged := false
	for i, incoming := range args.Entries {
		index := args.PrevLogIndex + i + 1
		if index <= len(n.Log) {
			existing := n.Log[index-1]
			if existing.Term == incoming.Term {
				if existing != incoming {
					return fail(existing.Term, index)
				}
				continue
			}
			if index <= n.CommitIndex {
				return fail(existing.Term, index)
			}
			n.Log = append(n.Log[:index-1], args.Entries[i:]...)
			logChanged = true
			break
		}
		n.Log = append(n.Log, args.Entries[i:]...)
		logChanged = true
		break
	}

	if args.LeaderCommit > n.CommitIndex {
		lastIndex, _ := lastLog(n.Log)
		newCommit := args.LeaderCommit
		if newCommit > lastIndex {
			newCommit = lastIndex
		}
		if newCommit > n.CommitIndex {
			n.CommitIndex = newCommit
		}
	}
	if termChanged || logChanged || n.CommitIndex > oldCommit {
		if err := n.persistLocked(); err != nil {
			n.CurrentTerm = oldTerm
			n.VotedFor = oldVote
			n.State = oldState
			n.LeaderID = oldLeader
			n.Log = oldLog
			n.CommitIndex = oldCommit
			n.mu.Unlock()
			return fmt.Errorf("persist AppendEntries state: %w", err)
		}
	}
	n.clearLeaderProgressLocked()

	reply.Term = n.CurrentTerm
	reply.Success = true
	reply.MatchIndex = args.PrevLogIndex + len(args.Entries)
	n.mu.Unlock()
	n.ResetElectionTimeout()
	return n.applyCommitted()
}

func (n *Node) SetStateMachine(stateMachine StateMachine) error {
	if stateMachine == nil {
		return errors.New("state machine cannot be nil")
	}
	n.mu.Lock()
	n.stateMachine = stateMachine
	n.mu.Unlock()
	return n.applyCommitted()
}

func (n *Node) Propose(command, key, value string) (LogEntry, error) {
	if command != CommandPut && command != CommandDelete && command != CommandNoop {
		return LogEntry{}, fmt.Errorf("unsupported Raft command %q", command)
	}
	if command == CommandDelete && value != "" {
		return LogEntry{}, errors.New("DELETE command cannot contain a value")
	}
	if command == CommandNoop && (key != "" || value != "") {
		return LogEntry{}, errors.New("NOOP command cannot contain a key or value")
	}

	n.mu.Lock()
	if n.State != Leader {
		n.mu.Unlock()
		return LogEntry{}, errors.New("only the leader can propose log entries")
	}
	entry := LogEntry{
		Term:    n.CurrentTerm,
		Index:   len(n.Log) + 1,
		Command: command,
		Key:     key,
		Value:   value,
	}
	oldLog := append([]LogEntry(nil), n.Log...)
	n.Log = append(n.Log, entry)
	n.ensureLeaderProgressLocked()
	if err := n.persistLocked(); err != nil {
		n.Log = oldLog
		n.mu.Unlock()
		return LogEntry{}, fmt.Errorf("persist proposed log entry: %w", err)
	}
	n.mu.Unlock()

	replicationErr := n.replicateAll()
	if err := n.advanceCommit(); err != nil {
		return entry, err
	}
	n.mu.RLock()
	committed := n.CommitIndex >= entry.Index
	n.mu.RUnlock()
	if !committed {
		if replicationErr != nil {
			return entry, fmt.Errorf("log entry %d remains uncommitted: %w", entry.Index, replicationErr)
		}
		return entry, fmt.Errorf("log entry %d remains uncommitted without a majority", entry.Index)
	}

	n.replicateAll()
	return entry, n.applyCommitted()
}

func (n *Node) ReadBarrier(ctx context.Context) (int, error) {
	if ctx == nil {
		return 0, errors.New("read barrier context cannot be nil")
	}

	n.mu.RLock()
	if n.State != Leader {
		n.mu.RUnlock()
		return 0, errors.New("read barrier requires the current leader")
	}
	term := n.CurrentTerm
	hasCommittedCurrentTermEntry := false
	for index := 0; index < n.CommitIndex; index++ {
		if n.Log[index].Term == term {
			hasCommittedCurrentTermEntry = true
			break
		}
	}
	n.mu.RUnlock()

	if !hasCommittedCurrentTermEntry {
		if _, err := n.Propose(CommandNoop, "", ""); err != nil {
			return 0, fmt.Errorf("establish current-term commit for read barrier: %w", err)
		}
	}

	n.mu.RLock()
	if n.State != Leader || n.CurrentTerm != term {
		n.mu.RUnlock()
		return 0, errors.New("leadership changed before read barrier")
	}
	peers := append([]Peer(nil), n.peers...)
	n.mu.RUnlock()

	results := make(chan error, len(peers))
	for _, peer := range peers {
		go func(peer Peer) {
			results <- n.replicatePeer(peer)
		}(peer)
	}

	acknowledgements := 1
	for range peers {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case err := <-results:
			if err == nil {
				acknowledgements++
			}
		}
	}
	if err := n.advanceCommit(); err != nil {
		return 0, err
	}
	if err := n.applyCommitted(); err != nil {
		return 0, err
	}

	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.State != Leader || n.CurrentTerm != term {
		return 0, errors.New("leadership changed during read barrier")
	}
	majority := (len(n.peers)+1)/2 + 1
	if acknowledgements < majority {
		return 0, fmt.Errorf("read barrier received %d acknowledgements; need %d", acknowledgements, majority)
	}
	for index := 0; index < n.CommitIndex; index++ {
		if n.Log[index].Term == term {
			return n.CommitIndex, nil
		}
	}
	return 0, errors.New("read barrier has no committed entry in the current term")
}

func (n *Node) RunReplicationLoop(ctx context.Context, interval time.Duration) error {
	if ctx == nil {
		return errors.New("replication context cannot be nil")
	}
	if interval <= 0 {
		return errors.New("heartbeat interval must be positive")
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		n.mu.RLock()
		isLeader := n.State == Leader
		n.mu.RUnlock()
		if isLeader {
			n.replicateAll()
		}

		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (n *Node) LastReplicationError() error {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.lastReplErr
}

func (n *Node) replicateAll() error {
	n.mu.RLock()
	if n.State != Leader {
		n.mu.RUnlock()
		return nil
	}
	peers := append([]Peer(nil), n.peers...)
	n.mu.RUnlock()

	results := make(chan error, len(peers))
	for _, peer := range peers {
		go func(peer Peer) {
			results <- n.replicatePeer(peer)
		}(peer)
	}

	var firstErr error
	for range peers {
		if err := <-results; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if commitErr := n.advanceCommit(); commitErr != nil && firstErr == nil {
		firstErr = commitErr
	}
	n.mu.Lock()
	n.lastReplErr = firstErr
	n.mu.Unlock()
	return firstErr
}

func (n *Node) replicatePeer(peer Peer) error {
	n.mu.Lock()
	n.ensureLeaderProgressLocked()
	peerLock := n.peerLocks[peer.ID]
	if peerLock == nil {
		peerLock = &sync.Mutex{}
		n.peerLocks[peer.ID] = peerLock
	}
	n.mu.Unlock()

	peerLock.Lock()
	defer peerLock.Unlock()

	for attempts := 0; ; attempts++ {
		n.mu.RLock()
		if n.State != Leader {
			n.mu.RUnlock()
			return nil
		}
		term := n.CurrentTerm
		next := n.nextIndex[peer.ID]
		if next < 1 {
			next = 1
		}
		lastIndex, _ := lastLog(n.Log)
		if attempts > lastIndex+1 {
			n.mu.RUnlock()
			return fmt.Errorf("AppendEntries to peer %q exceeded conflict retry limit", peer.ID)
		}
		if next > lastIndex+1 {
			next = lastIndex + 1
		}
		prevIndex := next - 1
		prevTerm := 0
		if prevIndex > 0 {
			prevTerm = n.Log[prevIndex-1].Term
		}
		entries := append([]LogEntry(nil), n.Log[next-1:]...)
		leaderCommit := n.CommitIndex
		n.mu.RUnlock()

		args := AppendEntriesArgs{
			Term:         term,
			LeaderID:     n.ID,
			PrevLogIndex: prevIndex,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: leaderCommit,
		}
		reply, err := sendAppendEntries(peer, args)
		if err != nil {
			return fmt.Errorf("AppendEntries to peer %q: %w", peer.ID, err)
		}
		if reply.ResponderID != peer.ID {
			return fmt.Errorf("AppendEntries response from unexpected node %q", reply.ResponderID)
		}
		if reply.Term > term {
			return n.observeHigherTerm(reply.Term)
		}
		if reply.Term != term {
			return fmt.Errorf("peer %q replied in unexpected term %d", peer.ID, reply.Term)
		}

		if reply.Success {
			if reply.MatchIndex < prevIndex || reply.MatchIndex > prevIndex+len(entries) {
				return fmt.Errorf("peer %q returned invalid match index %d", peer.ID, reply.MatchIndex)
			}
			n.mu.Lock()
			if n.State != Leader || n.CurrentTerm != term {
				n.mu.Unlock()
				return nil
			}
			if reply.MatchIndex > n.matchIndex[peer.ID] {
				n.matchIndex[peer.ID] = reply.MatchIndex
			}
			n.nextIndex[peer.ID] = n.matchIndex[peer.ID] + 1
			n.mu.Unlock()
			return n.advanceCommit()
		}

		n.mu.Lock()
		if n.State != Leader || n.CurrentTerm != term {
			n.mu.Unlock()
			return nil
		}
		retryNext := reply.ConflictIndex
		if reply.ConflictTerm != 0 {
			if index := lastIndexOfTerm(n.Log, reply.ConflictTerm); index > 0 {
				retryNext = index + 1
			}
		}
		if retryNext < 1 || retryNext >= next {
			retryNext = next - 1
		}
		if retryNext < 1 {
			retryNext = 1
		}
		n.nextIndex[peer.ID] = retryNext
		n.mu.Unlock()
	}
}

func (n *Node) advanceCommit() error {
	n.mu.Lock()
	if n.State != Leader {
		n.mu.Unlock()
		return nil
	}
	majority := (len(n.peers)+1)/2 + 1
	for index := len(n.Log); index > n.CommitIndex; index-- {
		if n.Log[index-1].Term != n.CurrentTerm {
			continue
		}
		votes := 1
		for _, peer := range n.peers {
			if n.matchIndex[peer.ID] >= index {
				votes++
			}
		}
		if votes < majority {
			continue
		}

		oldCommit := n.CommitIndex
		n.CommitIndex = index
		if err := n.persistLocked(); err != nil {
			n.CommitIndex = oldCommit
			n.mu.Unlock()
			return fmt.Errorf("persist committed log index: %w", err)
		}
		n.mu.Unlock()
		return n.applyCommitted()
	}
	n.mu.Unlock()
	return nil
}

func (n *Node) applyCommitted() error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.stateMachine == nil {
		return nil
	}
	for n.LastApplied < n.CommitIndex {
		index := n.LastApplied + 1
		if index > len(n.Log) || n.Log[index-1].Index != index {
			return fmt.Errorf("committed log index %d is missing", index)
		}
		entry := n.Log[index-1]
		var err error
		switch entry.Command {
		case CommandPut:
			err = n.stateMachine.Put(entry.Key, entry.Value)
		case CommandDelete:
			err = n.stateMachine.Delete(entry.Key)
		case CommandNoop:
		default:
			err = fmt.Errorf("unsupported committed command %q at index %d", entry.Command, index)
		}
		if err != nil {
			return fmt.Errorf("apply committed log index %d: %w", index, err)
		}
		n.LastApplied = index
	}
	return nil
}

func (n *Node) ensureLeaderProgressLocked() {
	if n.nextIndex == nil {
		n.nextIndex = make(map[string]int)
	}
	if n.matchIndex == nil {
		n.matchIndex = make(map[string]int)
	}
	if n.peerLocks == nil {
		n.peerLocks = make(map[string]*sync.Mutex)
	}
	lastIndex, _ := lastLog(n.Log)
	for _, peer := range n.peers {
		if n.nextIndex[peer.ID] == 0 {
			n.nextIndex[peer.ID] = lastIndex + 1
		}
		if n.peerLocks[peer.ID] == nil {
			n.peerLocks[peer.ID] = &sync.Mutex{}
		}
	}
}

func (n *Node) initializeLeaderProgressLocked() {
	n.nextIndex = make(map[string]int)
	n.matchIndex = make(map[string]int)
	n.peerLocks = make(map[string]*sync.Mutex)
	lastIndex, _ := lastLog(n.Log)
	for _, peer := range n.peers {
		n.nextIndex[peer.ID] = lastIndex + 1
		n.matchIndex[peer.ID] = 0
		n.peerLocks[peer.ID] = &sync.Mutex{}
	}
}

func (n *Node) clearLeaderProgressLocked() {
	n.nextIndex = make(map[string]int)
	n.matchIndex = make(map[string]int)
}

func validateIncomingEntries(args *AppendEntriesArgs) error {
	for i, entry := range args.Entries {
		expectedIndex := args.PrevLogIndex + i + 1
		if entry.Index != expectedIndex || entry.Term <= 0 || entry.Term > args.Term {
			return fmt.Errorf("invalid log entry at index %d", expectedIndex)
		}
		if entry.Command != CommandPut && entry.Command != CommandDelete && entry.Command != CommandNoop {
			return fmt.Errorf("unsupported log command %q", entry.Command)
		}
		if entry.Command == CommandDelete && entry.Value != "" {
			return fmt.Errorf("DELETE entry at index %d contains a value", entry.Index)
		}
		if entry.Command == CommandNoop && (entry.Key != "" || entry.Value != "") {
			return fmt.Errorf("NOOP entry at index %d contains a key or value", entry.Index)
		}
	}
	return nil
}

func validateRaftLog(entries []LogEntry) error {
	for i, entry := range entries {
		if entry.Index != i+1 || entry.Term <= 0 {
			return fmt.Errorf("invalid index or term at log position %d", i+1)
		}
		if entry.Command != CommandPut && entry.Command != CommandDelete && entry.Command != CommandNoop {
			return fmt.Errorf("unsupported command at log position %d", i+1)
		}
		if entry.Command == CommandDelete && entry.Value != "" {
			return fmt.Errorf("DELETE log entry at position %d contains a value", i+1)
		}
		if entry.Command == CommandNoop && (entry.Key != "" || entry.Value != "") {
			return fmt.Errorf("NOOP log entry at position %d contains a key or value", i+1)
		}
	}
	return nil
}

func lastIndexOfTerm(log []LogEntry, term int) int {
	for i := len(log) - 1; i >= 0; i-- {
		if log[i].Term == term {
			return log[i].Index
		}
	}
	return 0
}

func sendAppendEntries(peer Peer, args AppendEntriesArgs) (AppendEntriesReply, error) {
	connection, err := net.DialTimeout("tcp", peer.Address, requestVoteTimeout)
	if err != nil {
		return AppendEntriesReply{}, err
	}
	defer connection.Close()

	if err := connection.SetDeadline(time.Now().Add(requestVoteTimeout)); err != nil {
		return AppendEntriesReply{}, err
	}
	client := rpc.NewClient(connection)
	defer client.Close()

	var reply AppendEntriesReply
	if err := client.Call("Raft.AppendEntries", &args, &reply); err != nil {
		return AppendEntriesReply{}, err
	}
	return reply, nil
}
