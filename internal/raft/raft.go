package raft

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

// Config configures a Node.
type Config struct {
	// ID is this node's ID. It must be non-zero and appear in Peers.
	ID uint64
	// Peers lists the IDs of every cluster member, including ID.
	Peers []uint64

	Transport Transport
	Storage   Storage
	// ApplyCh receives committed entries and snapshots, in order. The
	// service must keep draining it; the node never blocks while holding
	// its lock, but replication of new commits to the service stalls while
	// the channel is full.
	ApplyCh chan<- ApplyMsg

	// ElectionTimeout is the minimum election timeout. Each wait is chosen
	// uniformly from [ElectionTimeout, 2*ElectionTimeout). Default 300ms.
	ElectionTimeout time.Duration
	// HeartbeatInterval is how often an idle leader contacts each follower.
	// It must be well below ElectionTimeout. Default 50ms.
	HeartbeatInterval time.Duration
	// RPCTimeout bounds each outgoing RPC. Default 2*HeartbeatInterval.
	RPCTimeout time.Duration
	// MaxEntriesPerRPC caps the entries in one AppendEntries. Default 256.
	MaxEntriesPerRPC int
	// DisablePreVote turns off the pre-vote phase. With pre-vote on (the
	// default), a node that was partitioned away cannot raise the cluster's
	// term, and so cannot depose a healthy leader, when it rejoins.
	DisablePreVote bool

	Logger *slog.Logger
}

func (c *Config) setDefaults() error {
	if c.ID == None {
		return errors.New("raft: config ID must be non-zero")
	}
	if !slices.Contains(c.Peers, c.ID) {
		return fmt.Errorf("raft: config Peers %v must include ID %d", c.Peers, c.ID)
	}
	if c.Transport == nil || c.Storage == nil || c.ApplyCh == nil {
		return errors.New("raft: Transport, Storage and ApplyCh are required")
	}
	if c.ElectionTimeout == 0 {
		c.ElectionTimeout = 300 * time.Millisecond
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 50 * time.Millisecond
	}
	if c.HeartbeatInterval*2 > c.ElectionTimeout {
		return fmt.Errorf("raft: HeartbeatInterval %v too close to ElectionTimeout %v", c.HeartbeatInterval, c.ElectionTimeout)
	}
	if c.RPCTimeout == 0 {
		c.RPCTimeout = 2 * c.HeartbeatInterval
	}
	if c.MaxEntriesPerRPC == 0 {
		c.MaxEntriesPerRPC = 256
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	return nil
}

// Node is one member of a Raft cluster.
//
// Concurrency model: a single mutex guards all Raft state. Background
// goroutines (one election ticker, one replicator per peer, one applier) take
// the lock to read or change state and always release it before doing I/O
// with peers or the service, so a slow peer or service never blocks the rest
// of the node. Persistence happens under the lock, before any reply that
// depends on the persisted state is sent, as Figure 2 requires.
//
// The one exception is the leader's own new entries (group commit, thesis
// section 10.2.1). Start appends in memory and returns; a persister goroutine
// saves the log outside the lock while the replicators send the same entries
// to followers in parallel. The leader counts itself towards a majority
// only once its save completes, so a write is never acknowledged before it
// is durable on a majority. Many Starts arriving during one save share the
// next one.
type Node struct {
	mu  sync.Mutex
	cfg Config
	log *slog.Logger

	// persistMu serialises Storage.Save calls. Lock order: mu, then
	// persistMu. Each encoded state carries a sequence number so an older
	// encoding never overwrites a newer one.
	persistMu   sync.Mutex
	persistSeq  uint64 // last sequence number handed out (guarded by mu)
	savedSeq    uint64 // sequence number of the stored state (guarded by persistMu)
	persistKick chan struct{}

	id    uint64
	peers []uint64 // every member except this node

	// Persistent state (Figure 2), saved before replying to RPCs.
	term     uint64
	votedFor uint64
	// entries[0] is a sentinel whose Index and Term are those of the last
	// entry covered by the snapshot (both 0 when there is no snapshot).
	// Real entries start at entries[1]; the entry with index i lives at
	// entries[i-entries[0].Index].
	entries  []Entry
	snapshot []byte

	// Volatile state.
	role             Role
	leaderID         uint64
	commitIndex      uint64
	lastApplied      uint64
	electionDeadline time.Time
	// lastLeaderContact is when this node last accepted an RPC from a
	// current leader. Pre-votes are refused while it is recent.
	lastLeaderContact time.Time
	preVoteRound      uint64 // identifies the current pre-vote, to ignore stale replies

	// Leader state, reinitialised on election.
	nextIndex  map[uint64]uint64
	matchIndex map[uint64]uint64

	// pendingSnapshot is a snapshot the applier must deliver to the
	// service before any further entries.
	pendingSnapshot *ApplyMsg

	applyCond *sync.Cond
	kick      map[uint64]chan struct{} // per-peer "replicate now" signals
	stopCh    chan struct{}
	stopped   bool
	ctx       context.Context // cancelled by Stop, aborting in-flight RPCs
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

// persistentState is what gets encoded into Storage.
type persistentState struct {
	Term     uint64
	VotedFor uint64
	Entries  []Entry
}

// NewNode creates a node, restores any persisted state, and starts its
// background goroutines. If a snapshot was persisted it is delivered on
// ApplyCh before any entries.
func NewNode(cfg Config) (*Node, error) {
	if err := cfg.setDefaults(); err != nil {
		return nil, err
	}
	n := &Node{
		cfg:     cfg,
		log:     cfg.Logger.With("node", cfg.ID),
		id:      cfg.ID,
		entries: []Entry{{}},
		role:    Follower,
		kick:    make(map[uint64]chan struct{}),
		stopCh:  make(chan struct{}),

		persistKick: make(chan struct{}, 1),
	}
	for _, p := range cfg.Peers {
		if p != cfg.ID {
			n.peers = append(n.peers, p)
			n.kick[p] = make(chan struct{}, 1)
		}
	}
	n.applyCond = sync.NewCond(&n.mu)
	n.ctx, n.cancel = context.WithCancel(context.Background())
	if err := n.restore(); err != nil {
		return nil, err
	}
	n.resetElectionTimer()

	n.wg.Add(3 + len(n.peers))
	go n.ticker()
	go n.applier()
	go n.persister()
	for _, p := range n.peers {
		go n.replicator(p)
	}
	return n, nil
}

func (n *Node) restore() error {
	data, err := n.cfg.Storage.ReadState()
	if err != nil {
		return fmt.Errorf("raft: read state: %w", err)
	}
	if len(data) > 0 {
		var ps persistentState
		if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&ps); err != nil {
			return fmt.Errorf("raft: decode state: %w", err)
		}
		if len(ps.Entries) == 0 {
			return errors.New("raft: persisted log has no sentinel entry")
		}
		n.term, n.votedFor, n.entries = ps.Term, ps.VotedFor, ps.Entries
	}
	snap, err := n.cfg.Storage.ReadSnapshot()
	if err != nil {
		return fmt.Errorf("raft: read snapshot: %w", err)
	}
	n.snapshot = snap
	base := n.entries[0]
	n.commitIndex, n.lastApplied = base.Index, base.Index
	if base.Index > 0 {
		n.pendingSnapshot = &ApplyMsg{
			SnapshotValid: true,
			Snapshot:      snap,
			SnapshotIndex: base.Index,
			SnapshotTerm:  base.Term,
		}
	}
	return nil
}

// persist saves state and, if snapshot is non-nil, a new snapshot. Callers
// hold n.mu. A storage failure means the node can no longer guarantee its
// promises (votes, acknowledged entries), so it panics rather than continue.
func (n *Node) persist(snapshot []byte) {
	if n.stopped {
		// A stopped node must not touch storage: a restarted node may
		// already own it.
		return
	}
	seq, state := n.encodeState()
	n.persistMu.Lock()
	defer n.persistMu.Unlock()
	n.save(seq, state, snapshot)
}

// encodeState captures the persistent state. Callers hold n.mu.
func (n *Node) encodeState() (seq uint64, state []byte) {
	var buf bytes.Buffer
	ps := persistentState{Term: n.term, VotedFor: n.votedFor, Entries: n.entries}
	if err := gob.NewEncoder(&buf).Encode(ps); err != nil {
		panic(fmt.Sprintf("raft: encode state: %v", err))
	}
	n.persistSeq++
	return n.persistSeq, buf.Bytes()
}

// save stores state unless a newer encoding is already stored. Callers hold
// n.persistMu.
func (n *Node) save(seq uint64, state, snapshot []byte) {
	if seq <= n.savedSeq {
		return
	}
	if err := n.cfg.Storage.Save(state, snapshot); err != nil {
		panic(fmt.Sprintf("raft: node %d cannot persist: %v", n.id, err))
	}
	n.savedSeq = seq
}

// persister saves a leader's newly appended entries off the lock and then
// counts the leader towards their majority. See the Node comment.
func (n *Node) persister() {
	defer n.wg.Done()
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.persistKick:
		}
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return
		}
		term, last := n.term, n.lastIndex()
		seq, state := n.encodeState()
		n.mu.Unlock()

		// A snapshot saved after this state was encoded has a higher
		// sequence number, so this save is skipped rather than pairing old
		// log bytes with a newer snapshot.
		n.persistMu.Lock()
		n.save(seq, state, nil)
		n.persistMu.Unlock()

		n.mu.Lock()
		// Everything up to last is now stored (by this save or a newer
		// one). A leader never truncates its own log within a term.
		if !n.stopped && n.role == Leader && n.term == term && last > n.matchIndex[n.id] {
			n.matchIndex[n.id] = last
			n.maybeCommit()
		}
		n.mu.Unlock()
	}
}

// ---- log helpers (callers hold n.mu) ----

func (n *Node) baseIndex() uint64 { return n.entries[0].Index }
func (n *Node) lastIndex() uint64 { return n.entries[len(n.entries)-1].Index }
func (n *Node) lastTerm() uint64  { return n.entries[len(n.entries)-1].Term }

// termAt returns the term of the entry at index i, which must lie in
// [baseIndex, lastIndex].
func (n *Node) termAt(i uint64) uint64 { return n.entries[i-n.baseIndex()].Term }

func (n *Node) majority() int { return (len(n.peers)+1)/2 + 1 }

// ---- public API ----

// Start proposes command for replication. It returns immediately; the
// command is committed if and when it later appears on ApplyCh at the
// returned index with the returned term. If this node is not the leader it
// returns isLeader=false and the ID of the leader it last heard from.
func (n *Node) Start(command []byte) (index, term uint64, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader || n.stopped {
		return 0, n.term, false
	}
	index = n.lastIndex() + 1
	n.entries = append(n.entries, Entry{Index: index, Term: n.term, Command: bytes.Clone(command)})
	// Persist and replicate in parallel; the persister counts this node
	// towards the majority once the entry is on disk.
	select {
	case n.persistKick <- struct{}{}:
	default: // a save is already pending and will include this entry
	}
	n.kickAll()
	return index, n.term, true
}

// State reports the current term and whether this node believes it leads.
func (n *Node) State() (term uint64, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.term, n.role == Leader
}

// LeaderID returns the leader this node last heard from, or None.
func (n *Node) LeaderID() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

// Status returns a snapshot of the node's state for metrics.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:            n.id,
		Role:          n.role,
		Term:          n.term,
		LeaderID:      n.leaderID,
		CommitIndex:   n.commitIndex,
		LastApplied:   n.lastApplied,
		LastLogIndex:  n.lastIndex(),
		SnapshotIndex: n.baseIndex(),
	}
}

// Snapshot tells Raft that the service has captured its state up to and
// including index, so the log up to index can be discarded. The service
// must only pass indexes it has already received on ApplyCh.
func (n *Node) Snapshot(index uint64, snapshot []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if index <= n.baseIndex() || index > n.lastApplied || index > n.lastIndex() {
		return
	}
	cut := index - n.baseIndex()
	kept := make([]Entry, 0, len(n.entries)-int(cut))
	kept = append(kept, Entry{Index: index, Term: n.termAt(index)}) // new sentinel
	kept = append(kept, n.entries[cut+1:]...)
	n.entries = kept
	n.snapshot = append([]byte{}, snapshot...) // non-nil: persist replaces the stored snapshot
	n.persist(n.snapshot)
	n.log.Debug("snapshot taken", "index", index)
}

// Stop shuts the node down. It is safe to call more than once.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	close(n.stopCh)
	n.cancel()
	n.applyCond.Broadcast()
	n.mu.Unlock()
	n.wg.Wait()
}

// ---- role transitions (callers hold n.mu) ----

func (n *Node) resetElectionTimer() {
	et := n.cfg.ElectionTimeout
	n.electionDeadline = time.Now().Add(et + rand.N(et))
}

// stepDown moves to follower in term (term >= n.term). Seeing a higher term
// clears the vote.
func (n *Node) stepDown(term uint64) {
	if term > n.term {
		n.term = term
		n.votedFor = None
		n.leaderID = None
		n.persist(nil)
	}
	if n.role != Follower {
		n.log.Debug("stepping down", "term", n.term, "from", n.role)
	}
	if n.role == Leader {
		// A leader never reset its timer while leading; without this it
		// would time out immediately and disrupt the new leader.
		n.resetElectionTimer()
	}
	n.role = Follower
}

func (n *Node) startElection() {
	n.role = Candidate
	n.term++
	n.votedFor = n.id
	n.leaderID = None
	n.persist(nil)
	n.resetElectionTimer()
	n.log.Debug("starting election", "term", n.term)

	if len(n.peers) == 0 {
		n.becomeLeader()
		return
	}
	args := &RequestVoteArgs{
		Term:         n.term,
		CandidateID:  n.id,
		LastLogIndex: n.lastIndex(),
		LastLogTerm:  n.lastTerm(),
	}
	votes := 1
	for _, p := range n.peers {
		n.wg.Add(1) // safe: callers hold n.mu and have checked !n.stopped
		go func(peer uint64) {
			defer n.wg.Done()
			ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
			defer cancel()
			reply, err := n.cfg.Transport.RequestVote(ctx, peer, args)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.stopped {
				return
			}
			if reply.Term > n.term {
				n.stepDown(reply.Term)
				return
			}
			// Ignore replies to an election we are no longer running.
			if n.role != Candidate || n.term != args.Term || !reply.VoteGranted {
				return
			}
			votes++
			if votes >= n.majority() {
				n.becomeLeader()
			}
		}(p)
	}
}

// startPreVote asks the other nodes whether they would vote for this node in
// the next term, without changing any persistent state. Only if a majority
// would does it start a real election. A node cut off from the cluster
// therefore keeps its term while partitioned, and cannot force a healthy
// leader to step down when it rejoins. Callers hold n.mu.
func (n *Node) startPreVote() {
	n.resetElectionTimer() // retry later if this round fails
	if len(n.peers) == 0 {
		n.startElection()
		return
	}
	n.preVoteRound++
	round, term := n.preVoteRound, n.term
	args := &RequestVoteArgs{
		Term:         n.term + 1,
		CandidateID:  n.id,
		LastLogIndex: n.lastIndex(),
		LastLogTerm:  n.lastTerm(),
		PreVote:      true,
	}
	n.log.Debug("starting pre-vote", "term", args.Term)
	votes := 1
	for _, p := range n.peers {
		n.wg.Add(1) // safe: callers hold n.mu and have checked !n.stopped
		go func(peer uint64) {
			defer n.wg.Done()
			ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
			defer cancel()
			reply, err := n.cfg.Transport.RequestVote(ctx, peer, args)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.stopped {
				return
			}
			if reply.Term > n.term {
				n.stepDown(reply.Term)
				return
			}
			// Ignore replies once this round is over: a newer round
			// started, the term moved on, or we found or became a leader.
			if n.preVoteRound != round || n.term != term || n.role == Leader || !reply.VoteGranted {
				return
			}
			votes++
			if votes == n.majority() {
				n.startElection()
			}
		}(p)
	}
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.leaderID = n.id
	n.log.Info("became leader", "term", n.term)
	// Append a no-op so entries from earlier terms can commit (they may
	// only be committed indirectly, through an entry of the current term;
	// see section 5.4.2 and Figure 8 of the paper).
	n.entries = append(n.entries, Entry{Index: n.lastIndex() + 1, Term: n.term})
	n.persist(nil)
	n.nextIndex = make(map[uint64]uint64, len(n.peers))
	n.matchIndex = make(map[uint64]uint64, len(n.peers)+1)
	for _, p := range n.peers {
		n.nextIndex[p] = n.lastIndex() + 1
		n.matchIndex[p] = 0
	}
	n.matchIndex[n.id] = n.lastIndex()
	n.maybeCommit()
	n.kickAll()
}

func (n *Node) kickAll() {
	for _, p := range n.peers {
		select {
		case n.kick[p] <- struct{}{}:
		default:
		}
	}
}

// maybeCommit advances commitIndex to the highest index stored on a
// majority, provided that entry is from the current term (section 5.4.2).
func (n *Node) maybeCommit() {
	for idx := n.lastIndex(); idx > n.commitIndex && idx > n.baseIndex(); idx-- {
		if n.termAt(idx) != n.term {
			// Entries are in term order, so no earlier index qualifies.
			return
		}
		count := 0
		for _, m := range n.matchIndex {
			if m >= idx {
				count++
			}
		}
		if count >= n.majority() {
			n.commitIndex = idx
			n.applyCond.Broadcast()
			return
		}
	}
}

// ---- background goroutines ----

// ticker starts an election whenever a non-leader's timer expires.
func (n *Node) ticker() {
	defer n.wg.Done()
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-t.C:
		}
		n.mu.Lock()
		if !n.stopped && n.role != Leader && time.Now().After(n.electionDeadline) {
			if n.cfg.DisablePreVote {
				n.startElection()
			} else {
				n.startPreVote()
			}
		}
		n.mu.Unlock()
	}
}

// replicator keeps one follower up to date. It sends at most one RPC to its
// peer at a time, so requests to a peer are never reordered by this node,
// and a slow or partitioned peer only ever ties up its own goroutine.
func (n *Node) replicator(peer uint64) {
	defer n.wg.Done()
	hb := time.NewTimer(n.cfg.HeartbeatInterval)
	defer hb.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.kick[peer]:
		case <-hb.C:
		}
		for n.replicateOnce(peer) {
			select {
			case <-n.stopCh:
				return
			default:
			}
		}
		hb.Reset(n.cfg.HeartbeatInterval)
	}
}

// replicateOnce sends one AppendEntries or InstallSnapshot to peer if this
// node is leader. It reports whether more entries are immediately ready to
// send (the peer is behind and the last RPC succeeded or found a conflict).
func (n *Node) replicateOnce(peer uint64) bool {
	n.mu.Lock()
	if n.role != Leader || n.stopped {
		n.mu.Unlock()
		return false
	}
	next := n.nextIndex[peer]
	if next <= n.baseIndex() {
		args := &InstallSnapshotArgs{
			Term:              n.term,
			LeaderID:          n.id,
			LastIncludedIndex: n.baseIndex(),
			LastIncludedTerm:  n.entries[0].Term,
			Data:              n.snapshot,
		}
		n.mu.Unlock()
		return n.sendSnapshot(peer, args)
	}

	prev := next - 1
	end := min(n.lastIndex(), prev+uint64(n.cfg.MaxEntriesPerRPC))
	args := &AppendEntriesArgs{
		Term:         n.term,
		LeaderID:     n.id,
		PrevLogIndex: prev,
		PrevLogTerm:  n.termAt(prev),
		Entries:      slices.Clone(n.entries[next-n.baseIndex() : end-n.baseIndex()+1]),
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
	reply, err := n.cfg.Transport.AppendEntries(ctx, peer, args)
	cancel()
	if err != nil {
		return false
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return false
	}
	if reply.Term > n.term {
		n.stepDown(reply.Term)
		return false
	}
	if n.role != Leader || n.term != args.Term {
		return false
	}
	if reply.Success {
		match := args.PrevLogIndex + uint64(len(args.Entries))
		if match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
		}
		n.nextIndex[peer] = max(n.nextIndex[peer], match+1)
		n.maybeCommit()
		return n.nextIndex[peer] <= n.lastIndex()
	}

	if reply.ConflictIndex == 0 {
		// A refusal with no conflict information (e.g. from a node that
		// is shutting down). Wait for the next heartbeat instead of
		// retrying in a tight loop.
		return false
	}
	// Log mismatch: back up using the follower's conflict hint.
	newNext := reply.ConflictIndex
	if reply.ConflictTerm != 0 {
		// If we have entries from ConflictTerm, retry just after our last
		// one; otherwise skip the follower's whole ConflictTerm.
		for i := n.lastIndex(); i > n.baseIndex(); i-- {
			t := n.termAt(i)
			if t == reply.ConflictTerm {
				newNext = i + 1
				break
			}
			if t < reply.ConflictTerm {
				break
			}
		}
	}
	// Never back up past what we know the follower has, and never beyond
	// the end of our own log.
	newNext = max(newNext, n.matchIndex[peer]+1, 1)
	newNext = min(newNext, n.lastIndex()+1)
	n.nextIndex[peer] = newNext
	return true
}

func (n *Node) sendSnapshot(peer uint64, args *InstallSnapshotArgs) bool {
	ctx, cancel := context.WithTimeout(n.ctx, 4*n.cfg.RPCTimeout)
	reply, err := n.cfg.Transport.InstallSnapshot(ctx, peer, args)
	cancel()
	if err != nil {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return false
	}
	if reply.Term > n.term {
		n.stepDown(reply.Term)
		return false
	}
	if n.role != Leader || n.term != args.Term {
		return false
	}
	n.matchIndex[peer] = max(n.matchIndex[peer], args.LastIncludedIndex)
	n.nextIndex[peer] = max(n.nextIndex[peer], args.LastIncludedIndex+1)
	n.maybeCommit()
	return n.nextIndex[peer] <= n.lastIndex()
}

// applier delivers committed entries and installed snapshots to the service
// in order. It is the only goroutine that sends on ApplyCh.
func (n *Node) applier() {
	defer n.wg.Done()
	n.mu.Lock()
	defer n.mu.Unlock()
	for {
		for !n.stopped && n.pendingSnapshot == nil && n.lastApplied >= n.commitIndex {
			n.applyCond.Wait()
		}
		if n.stopped {
			return
		}

		var msgs []ApplyMsg
		if n.pendingSnapshot != nil {
			msgs = append(msgs, *n.pendingSnapshot)
			n.pendingSnapshot = nil
		} else {
			// Claim the batch before unlocking, so a concurrent
			// InstallSnapshot sees an up-to-date lastApplied.
			for i := n.lastApplied + 1; i <= n.commitIndex; i++ {
				e := n.entries[i-n.baseIndex()]
				msgs = append(msgs, ApplyMsg{
					CommandValid: true,
					Command:      e.Command,
					CommandIndex: e.Index,
					CommandTerm:  e.Term,
				})
			}
			n.lastApplied = n.commitIndex
		}

		n.mu.Unlock()
		for _, m := range msgs {
			select {
			case n.cfg.ApplyCh <- m:
			case <-n.stopCh:
				n.mu.Lock()
				return
			}
		}
		n.mu.Lock()
	}
}

// ---- RPC handlers ----

// HandleRequestVote implements the receiver side of RequestVote.
func (n *Node) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		// We can no longer persist, so we must not promise anything.
		return &RequestVoteReply{Term: n.term}
	}
	// Election restriction (section 5.4.1): only vote for a candidate whose
	// log is at least as up to date as ours.
	upToDate := args.LastLogTerm > n.lastTerm() ||
		(args.LastLogTerm == n.lastTerm() && args.LastLogIndex >= n.lastIndex())

	if args.PreVote {
		// Answer as we would to a real request in args.Term, but change
		// nothing: no term update, no vote recorded, no timer reset. Refuse
		// while we lead or still hear from a leader, so a node that merely
		// lost contact cannot start an election the others don't need.
		heardLeader := n.role == Leader || time.Since(n.lastLeaderContact) < n.cfg.ElectionTimeout
		return &RequestVoteReply{
			Term:        n.term,
			VoteGranted: args.Term > n.term && upToDate && !heardLeader,
		}
	}

	if args.Term > n.term {
		n.stepDown(args.Term)
	}
	reply := &RequestVoteReply{Term: n.term}
	if args.Term < n.term {
		return reply
	}
	if (n.votedFor == None || n.votedFor == args.CandidateID) && upToDate {
		if n.votedFor != args.CandidateID {
			n.votedFor = args.CandidateID
			n.persist(nil)
		}
		n.resetElectionTimer()
		reply.VoteGranted = true
	}
	return reply
}

// HandleAppendEntries implements the receiver side of AppendEntries.
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return &AppendEntriesReply{Term: n.term}
	}
	if args.Term > n.term {
		n.stepDown(args.Term)
	}
	reply := &AppendEntriesReply{Term: n.term}
	if args.Term < n.term {
		return reply
	}
	// A valid leader exists for this term.
	if n.role != Follower {
		n.stepDown(args.Term)
	}
	n.leaderID = args.LeaderID
	n.lastLeaderContact = time.Now()
	n.resetElectionTimer()

	prev, prevTerm, entries := args.PrevLogIndex, args.PrevLogTerm, args.Entries
	if prev < n.baseIndex() {
		// The leader is resending entries we have already snapshotted.
		// Everything up to baseIndex is committed and therefore matches,
		// so drop the overlap and resume from our snapshot point.
		skip := n.baseIndex() - prev
		if skip >= uint64(len(entries)) {
			reply.Success = true
			return reply
		}
		entries = entries[skip:]
		prev, prevTerm = n.baseIndex(), n.entries[0].Term
	}

	if prev > n.lastIndex() {
		reply.ConflictIndex = n.lastIndex() + 1
		return reply
	}
	if t := n.termAt(prev); t != prevTerm {
		reply.ConflictTerm = t
		i := prev
		for i > n.baseIndex()+1 && n.termAt(i-1) == t {
			i--
		}
		reply.ConflictIndex = i
		return reply
	}

	// Append new entries, truncating only on a real conflict, so a delayed
	// AppendEntries can never remove entries a newer one already added.
	changed := false
	for i, e := range entries {
		if e.Index > n.lastIndex() {
			n.entries = append(n.entries, entries[i:]...)
			changed = true
			break
		}
		if n.termAt(e.Index) != e.Term {
			n.entries = append(n.entries[:e.Index-n.baseIndex()], entries[i:]...)
			changed = true
			break
		}
	}
	if changed {
		n.persist(nil)
	}

	// commitIndex only moves forward: a delayed AppendEntries carrying
	// fewer entries must not lower it.
	if c := min(args.LeaderCommit, prev+uint64(len(entries))); c > n.commitIndex {
		n.commitIndex = c
		n.applyCond.Broadcast()
	}
	reply.Success = true
	return reply
}

// HandleInstallSnapshot implements the receiver side of InstallSnapshot.
func (n *Node) HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return &InstallSnapshotReply{Term: n.term}
	}
	if args.Term > n.term {
		n.stepDown(args.Term)
	}
	reply := &InstallSnapshotReply{Term: n.term}
	if args.Term < n.term {
		return reply
	}
	if n.role != Follower {
		n.stepDown(args.Term)
	}
	n.leaderID = args.LeaderID
	n.lastLeaderContact = time.Now()
	n.resetElectionTimer()

	if args.LastIncludedIndex <= n.commitIndex || args.LastIncludedIndex <= n.lastApplied {
		return reply // we already have everything this snapshot covers
	}

	// Keep any log suffix that follows the snapshot and agrees with it.
	var suffix []Entry
	if args.LastIncludedIndex < n.lastIndex() && n.termAt(args.LastIncludedIndex) == args.LastIncludedTerm {
		suffix = n.entries[args.LastIncludedIndex-n.baseIndex()+1:]
	}
	entries := make([]Entry, 0, 1+len(suffix))
	entries = append(entries, Entry{Index: args.LastIncludedIndex, Term: args.LastIncludedTerm})
	n.entries = append(entries, suffix...)
	n.snapshot = append([]byte{}, args.Data...) // non-nil, even for an empty snapshot
	n.persist(n.snapshot)

	n.commitIndex = args.LastIncludedIndex
	n.lastApplied = args.LastIncludedIndex
	n.pendingSnapshot = &ApplyMsg{
		SnapshotValid: true,
		Snapshot:      n.snapshot,
		SnapshotIndex: args.LastIncludedIndex,
		SnapshotTerm:  args.LastIncludedTerm,
	}
	n.applyCond.Broadcast()
	n.log.Debug("installed snapshot", "index", args.LastIncludedIndex)
	return reply
}
