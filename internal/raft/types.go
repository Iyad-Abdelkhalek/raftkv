// Package raft implements the Raft consensus algorithm as described in
// "In Search of an Understandable Consensus Algorithm (Extended Version)"
// by Ongaro and Ousterhout, including log compaction via snapshots and the
// accelerated log backtracking optimisation from section 5.3.
//
// The package is transport- and storage-agnostic: a Node talks to its peers
// through a Transport and persists its state through a Storage, so the same
// code runs over gRPC in production and over a simulated, fault-injecting
// network in tests.
package raft

import (
	"context"
	"fmt"
)

// None is the zero node ID. Real node IDs must be non-zero.
const None uint64 = 0

// Role is the role a node currently plays in the cluster.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return fmt.Sprintf("Role(%d)", int(r))
	}
}

// Entry is a single replicated log entry. An entry with an empty Command is
// a no-op that a new leader appends to commit entries from earlier terms;
// services should ignore it.
type Entry struct {
	Index   uint64
	Term    uint64
	Command []byte
}

// RequestVoteArgs is the RequestVote RPC request (Figure 2).
type RequestVoteArgs struct {
	Term         uint64
	CandidateID  uint64
	LastLogIndex uint64
	LastLogTerm  uint64
	// PreVote marks a pre-vote (Raft thesis section 9.6): Term is the term
	// the candidate would use, and granting it changes no state on the
	// receiver. A candidate only starts a real election, which increments
	// its term, once a majority would vote for it.
	PreVote bool
}

// RequestVoteReply is the RequestVote RPC response.
type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

// AppendEntriesArgs is the AppendEntries RPC request (Figure 2).
type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     uint64
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
}

// AppendEntriesReply is the AppendEntries RPC response. When Success is
// false because of a log mismatch, ConflictTerm and ConflictIndex let the
// leader skip a whole term of entries per round trip instead of one entry.
type AppendEntriesReply struct {
	Term    uint64
	Success bool
	// ConflictTerm is the term of the follower's entry at PrevLogIndex, or 0
	// if the follower's log is too short to contain PrevLogIndex.
	ConflictTerm uint64
	// ConflictIndex is the first index the follower stores for ConflictTerm,
	// or the follower's last index + 1 when ConflictTerm is 0.
	ConflictIndex uint64
}

// InstallSnapshotArgs is the InstallSnapshot RPC request (Figure 13). This
// implementation sends the whole snapshot in one message.
type InstallSnapshotArgs struct {
	Term              uint64
	LeaderID          uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Data              []byte
}

// InstallSnapshotReply is the InstallSnapshot RPC response.
type InstallSnapshotReply struct {
	Term uint64
}

// ApplyMsg is delivered on the apply channel, in log order, for every
// committed entry and for every snapshot the service must load.
type ApplyMsg struct {
	CommandValid bool
	Command      []byte
	CommandIndex uint64
	CommandTerm  uint64

	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex uint64
	SnapshotTerm  uint64
}

// Transport sends RPCs to peers. Implementations must be safe for concurrent
// use and should honour ctx cancellation.
type Transport interface {
	RequestVote(ctx context.Context, to uint64, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, to uint64, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, to uint64, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}

// Handler is the server side of the Raft RPCs. *Node implements it; a
// transport's server dispatches incoming requests to it.
type Handler interface {
	HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply
	HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply
	HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply
}

// Status is a point-in-time view of a node, used for metrics and debugging.
type Status struct {
	ID            uint64
	Role          Role
	Term          uint64
	LeaderID      uint64
	CommitIndex   uint64
	LastApplied   uint64
	LastLogIndex  uint64
	SnapshotIndex uint64
}
