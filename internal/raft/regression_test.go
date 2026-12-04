package raft

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Deterministic regression tests for bugs found in review. Each drives a
// single node directly through its RPC handlers.

type deadTransport struct{}

var errDead = errors.New("unreachable")

func (deadTransport) RequestVote(context.Context, uint64, *RequestVoteArgs) (*RequestVoteReply, error) {
	return nil, errDead
}
func (deadTransport) AppendEntries(context.Context, uint64, *AppendEntriesArgs) (*AppendEntriesReply, error) {
	return nil, errDead
}
func (deadTransport) InstallSnapshot(context.Context, uint64, *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return nil, errDead
}

// newFollower starts node 1 of {1,2,3} with timeouts long enough that it
// never starts an election during a test, and drains its apply channel.
func newFollower(t *testing.T, st Storage) (*Node, <-chan ApplyMsg) {
	t.Helper()
	ch := make(chan ApplyMsg, 1024)
	n, err := NewNode(Config{
		ID: 1, Peers: []uint64{1, 2, 3}, Transport: deadTransport{}, Storage: st, ApplyCh: ch,
		ElectionTimeout: time.Hour, HeartbeatInterval: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	return n, ch
}

func entries(from, to, term uint64) []Entry {
	var es []Entry
	for i := from; i <= to; i++ {
		es = append(es, Entry{Index: i, Term: term, Command: []byte{byte(i)}})
	}
	return es
}

func waitApplied(t *testing.T, ch <-chan ApplyMsg, index uint64) {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case m := <-ch:
			if (m.CommandValid && m.CommandIndex >= index) || (m.SnapshotValid && m.SnapshotIndex >= index) {
				return
			}
		case <-timeout:
			t.Fatalf("index %d never applied", index)
		}
	}
}

// A stopped node cannot persist, so it must not grant votes or accept
// entries: a restarted node would not remember the promise.
func TestStoppedNodePromisesNothing(t *testing.T) {
	n, _ := newFollower(t, NewMemoryStorage())
	n.Stop()
	if r := n.HandleRequestVote(&RequestVoteArgs{Term: 5, CandidateID: 2}); r.VoteGranted {
		t.Fatal("stopped node granted a vote")
	}
	r := n.HandleAppendEntries(&AppendEntriesArgs{Term: 5, LeaderID: 2, Entries: entries(1, 3, 5)})
	if r.Success {
		t.Fatal("stopped node accepted entries")
	}
}

// A delayed AppendEntries with fewer entries must not lower commitIndex
// (Figure 2, AppendEntries receiver rule 5 only ever raises it).
func TestCommitIndexNeverDecreases(t *testing.T) {
	n, ch := newFollower(t, NewMemoryStorage())
	n.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: 2, Entries: entries(1, 10, 1), LeaderCommit: 12})
	waitApplied(t, ch, 10)
	// The stale message: sent earlier, delivered later.
	n.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: 2, PrevLogIndex: 3, PrevLogTerm: 1, Entries: entries(4, 5, 1), LeaderCommit: 12})
	if got := n.Status().CommitIndex; got != 10 {
		t.Fatalf("commitIndex went from 10 to %d", got)
	}
	// And a snapshot below what was applied must be ignored.
	n.HandleInstallSnapshot(&InstallSnapshotArgs{Term: 1, LeaderID: 2, LastIncludedIndex: 8, LastIncludedTerm: 1, Data: []byte("s8")})
	if st := n.Status(); st.LastApplied != 10 || st.SnapshotIndex != 0 {
		t.Fatalf("old snapshot rolled the node back: %+v", st)
	}
}

// An empty snapshot must replace the stored one, not leave the old bytes
// paired with a newer index.
func TestEmptySnapshotReplacesOld(t *testing.T) {
	st := NewMemoryStorage()
	n, ch := newFollower(t, st)
	n.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: 2, Entries: entries(1, 6, 1), LeaderCommit: 6})
	waitApplied(t, ch, 6)
	n.Snapshot(3, []byte("svc@3"))
	n.Snapshot(6, nil)
	if snap, _ := st.ReadSnapshot(); len(snap) != 0 {
		t.Fatalf("stored snapshot is %q, want empty", snap)
	}
}

// A deposed leader must get a fresh election timeout, or it immediately
// starts an election that unseats the new leader.
func TestDeposedLeaderResetsTimer(t *testing.T) {
	ch := make(chan ApplyMsg, 16)
	n, err := NewNode(Config{
		ID: 1, Peers: []uint64{1}, Transport: deadTransport{}, Storage: NewMemoryStorage(), ApplyCh: ch,
		ElectionTimeout: 200 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Stop()
	deadline := time.Now().Add(5 * time.Second)
	for _, leader := n.State(); !leader; _, leader = n.State() {
		if time.Now().After(deadline) {
			t.Fatal("single node never became leader")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Lead for longer than any election timeout, so the deadline set when
	// the election started is long past.
	time.Sleep(2*n.cfg.ElectionTimeout + 50*time.Millisecond)
	term, _ := n.State()
	n.mu.Lock()
	n.stepDown(term + 1)
	ok := time.Until(n.electionDeadline) >= n.cfg.ElectionTimeout/2
	n.mu.Unlock()
	if !ok {
		t.Fatal("deposed leader kept an expired election deadline")
	}
}

func TestFileStorage(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a", "b") // parents are created too
	s, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.Save([]byte("state1"), []byte("snap1")))
	must(s.Save([]byte("state2"), nil)) // nil keeps the snapshot

	// A temp file left by a crash mid-save is cleaned up on open.
	must(os.WriteFile(filepath.Join(dir, fileName+".tmp-123"), []byte("junk"), 0o644))

	s2, err := OpenFileStorage(dir)
	must(err)
	state, _ := s2.ReadState()
	snap, _ := s2.ReadSnapshot()
	if !bytes.Equal(state, []byte("state2")) || !bytes.Equal(snap, []byte("snap1")) {
		t.Fatalf("reopened storage has %q / %q", state, snap)
	}
	if stale, _ := filepath.Glob(filepath.Join(dir, fileName+".tmp-*")); len(stale) != 0 {
		t.Fatalf("stale temp files remain: %v", stale)
	}

	// Corruption is detected, not silently loaded.
	path := filepath.Join(dir, fileName)
	data, _ := os.ReadFile(path)
	data[len(data)-1] ^= 0xff
	must(os.WriteFile(path, data, 0o644))
	if _, err := OpenFileStorage(dir); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("corrupt file opened with err=%v, want ErrCorrupt", err)
	}
}

// A node restarted from FileStorage recovers its term, vote and log.
func TestRestartFromFileStorage(t *testing.T) {
	dir := t.TempDir()
	st, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	n, ch := newFollower(t, st)
	n.HandleRequestVote(&RequestVoteArgs{Term: 3, CandidateID: 2, LastLogIndex: 0, LastLogTerm: 0})
	n.HandleAppendEntries(&AppendEntriesArgs{Term: 3, LeaderID: 2, Entries: entries(1, 5, 3), LeaderCommit: 5})
	waitApplied(t, ch, 5)
	n.Stop()

	st2, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	n2, _ := newFollower(t, st2)
	s := n2.Status()
	if s.Term != 3 || s.LastLogIndex != 5 {
		t.Fatalf("restarted with term %d, last index %d; want 3, 5", s.Term, s.LastLogIndex)
	}
	if r := n2.HandleRequestVote(&RequestVoteArgs{Term: 3, CandidateID: 3, LastLogIndex: 9, LastLogTerm: 3}); r.VoteGranted {
		t.Fatal("restarted node voted twice in term 3")
	}
}
