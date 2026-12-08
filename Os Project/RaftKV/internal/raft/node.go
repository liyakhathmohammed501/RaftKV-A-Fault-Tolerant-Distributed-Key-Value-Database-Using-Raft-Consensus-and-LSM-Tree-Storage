package raft

import "sync"

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

type LogEntry struct {
	Term    int
	Index   int
	Command string
	Key     string
	Value   string
}

type NodeSnapshot struct {
	ID          string
	State       State
	CurrentTerm int
	VotedFor    string
	Log         []LogEntry
	CommitIndex int
	LastApplied int
	LeaderID    string
}

type Node struct {
	mu          sync.RWMutex
	ID          string
	State       State
	CurrentTerm int
	VotedFor    string
	Log         []LogEntry
	CommitIndex int
	LastApplied int
	LeaderID    string

	peers         []Peer
	statePath     string
	electionReset chan struct{}
	nextIndex     map[string]int
	matchIndex    map[string]int
	peerLocks     map[string]*sync.Mutex
	stateMachine  StateMachine
	lastReplErr   error
}

func (n *Node) Snapshot() NodeSnapshot {
	n.mu.RLock()
	defer n.mu.RUnlock()

	return NodeSnapshot{
		ID:          n.ID,
		State:       n.State,
		CurrentTerm: n.CurrentTerm,
		VotedFor:    n.VotedFor,
		Log:         append([]LogEntry(nil), n.Log...),
		CommitIndex: n.CommitIndex,
		LastApplied: n.LastApplied,
		LeaderID:    n.LeaderID,
	}
}

func NewNode(id string) *Node {
	return &Node{
		ID:            id,
		State:         Follower,
		Log:           make([]LogEntry, 0),
		electionReset: make(chan struct{}, 1),
		nextIndex:     make(map[string]int),
		matchIndex:    make(map[string]int),
		peerLocks:     make(map[string]*sync.Mutex),
	}
}
