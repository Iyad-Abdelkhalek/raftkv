package raft_test

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Iyad-Abdelkhalek/raftkv/internal/raft"
	"github.com/Iyad-Abdelkhalek/raftkv/internal/transport/memnet"
)

// Timing used by every test. Elections must finish well inside
// electionWait even on an unreliable network.
const (
	testElectionTimeout = 150 * time.Millisecond
	testHeartbeat       = 30 * time.Millisecond
	electionWait        = 2 * time.Second
	snapshotEvery       = 10 // services snapshot every N applied entries in snapshot tests
	noop                = -1 // recorded value for a leader no-op entry
)

// cluster runs n Raft nodes over a memnet network and checks, on every
// applied message, that no two nodes ever apply different commands at the
// same index and that each node applies entries in order.
type cluster struct {
	t        *testing.T
	n        int
	net      *memnet.Network
	snapshot bool

	mu        sync.Mutex
	nodes     map[uint64]*raft.Node
	storage   map[uint64]*raft.MemoryStorage
	connected map[uint64]bool
	applied   map[uint64]map[uint64]int // node -> index -> command value (this incarnation)
	lastApply map[uint64]uint64         // node -> last index applied (this incarnation)
	committed map[uint64]int            // index -> value, across all nodes and restarts
	gen       map[uint64]int            // node -> incarnation number
	failure   string
	stops     map[uint64]chan struct{}
	start     time.Time
	noPreVote bool // start nodes with Config.DisablePreVote
}

func newCluster(t *testing.T, n int, reliable, snapshot bool) *cluster {
	t.Helper()
	c := &cluster{
		t:         t,
		n:         n,
		net:       memnet.New(),
		snapshot:  snapshot,
		nodes:     map[uint64]*raft.Node{},
		storage:   map[uint64]*raft.MemoryStorage{},
		connected: map[uint64]bool{},
		applied:   map[uint64]map[uint64]int{},
		lastApply: map[uint64]uint64{},
		committed: map[uint64]int{},
		gen:       map[uint64]int{},
		stops:     map[uint64]chan struct{}{},
		start:     time.Now(),
	}
	c.net.SetReliable(reliable)
	for _, id := range c.ids() {
		c.storage[id] = raft.NewMemoryStorage()
		c.startNode(id)
		c.connect(id)
	}
	t.Cleanup(c.cleanup)
	return c
}

func (c *cluster) ids() []uint64 {
	ids := make([]uint64, c.n)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	return ids
}

// startNode boots node id from a copy of what it last persisted.
func (c *cluster) startNode(id uint64) {
	c.crash(id)
	c.mu.Lock()
	st := c.storage[id].Clone()
	c.storage[id] = st
	c.applied[id] = map[uint64]int{}
	c.lastApply[id] = 0
	c.gen[id]++
	gen := c.gen[id]
	stop := make(chan struct{})
	c.stops[id] = stop
	noPreVote := c.noPreVote
	c.mu.Unlock()

	applyCh := make(chan raft.ApplyMsg)
	node, err := raft.NewNode(raft.Config{
		ID:                id,
		Peers:             c.ids(),
		Transport:         c.net.Transport(id),
		Storage:           st,
		ApplyCh:           applyCh,
		ElectionTimeout:   testElectionTimeout,
		HeartbeatInterval: testHeartbeat,
		DisablePreVote:    noPreVote,
	})
	if err != nil {
		c.t.Fatalf("start node %d: %v", id, err)
	}
	go c.applyLoop(id, gen, node, applyCh, stop)

	c.mu.Lock()
	c.nodes[id] = node
	c.mu.Unlock()
	c.net.Register(id, node)
	c.mu.Lock()
	up := c.connected[id]
	c.mu.Unlock()
	if up {
		c.net.Connect(id)
	} else {
		c.net.Disconnect(id)
	}
}

// crash stops node id, keeping exactly what it had persisted.
func (c *cluster) crash(id uint64) {
	c.mu.Lock()
	node := c.nodes[id]
	delete(c.nodes, id)
	if s, ok := c.stops[id]; ok {
		close(s)
		delete(c.stops, id)
	}
	c.mu.Unlock()
	c.net.Unregister(id)
	if node != nil {
		node.Stop() // after this the node writes nothing more
	}
	c.mu.Lock()
	if st, ok := c.storage[id]; ok {
		c.storage[id] = st.Clone()
	}
	c.mu.Unlock()
}

func (c *cluster) applyLoop(id uint64, gen int, node *raft.Node, ch <-chan raft.ApplyMsg, stop <-chan struct{}) {
	for {
		var m raft.ApplyMsg
		select {
		case m = <-ch:
		case <-stop:
			return
		}
		switch {
		case m.SnapshotValid:
			c.loadSnapshot(id, gen, m)
		case m.CommandValid:
			c.applyCommand(id, gen, node, m)
		}
	}
}

func (c *cluster) applyCommand(id uint64, gen int, node *raft.Node, m raft.ApplyMsg) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gen[id] != gen {
		return // a message for a crashed incarnation
	}
	if m.CommandIndex != c.lastApply[id]+1 {
		c.fail("node %d applied index %d out of order (last %d)", id, m.CommandIndex, c.lastApply[id])
		return
	}
	c.lastApply[id] = m.CommandIndex
	v := noop
	if len(m.Command) > 0 {
		v = decode(m.Command)
	}
	c.record(id, m.CommandIndex, v)
	c.applied[id][m.CommandIndex] = v

	if c.snapshot && m.CommandIndex%snapshotEvery == 0 {
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(c.applied[id]); err != nil {
			c.fail("encode snapshot: %v", err)
		}
		// Raft must not block on its own lock here: call outside c.mu.
		data, idx := buf.Bytes(), m.CommandIndex
		c.mu.Unlock()
		node.Snapshot(idx, data)
		c.mu.Lock()
	}
}

// record checks that value v at index agrees with everything ever applied
// at that index, on any node, in any incarnation. Callers hold c.mu.
func (c *cluster) record(id, index uint64, v int) {
	if prev, ok := c.committed[index]; ok && prev != v {
		c.fail("index %d: node %d applied %d but %d was applied there before", index, id, v, prev)
		return
	}
	c.committed[index] = v
}

func (c *cluster) loadSnapshot(id uint64, gen int, m raft.ApplyMsg) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gen[id] != gen {
		return
	}
	if c.lastApply[id] != 0 && m.SnapshotIndex <= c.lastApply[id] {
		c.fail("node %d: snapshot at %d delivered after applying %d", id, m.SnapshotIndex, c.lastApply[id])
		return
	}
	applied := map[uint64]int{}
	if len(m.Snapshot) > 0 {
		if err := gob.NewDecoder(bytes.NewReader(m.Snapshot)).Decode(&applied); err != nil {
			c.fail("node %d: decode snapshot: %v", id, err)
			return
		}
	}
	for idx, v := range applied {
		if idx > m.SnapshotIndex {
			c.fail("node %d: snapshot at %d contains index %d", id, m.SnapshotIndex, idx)
		}
		c.record(id, idx, v)
	}
	c.applied[id] = applied
	c.lastApply[id] = m.SnapshotIndex
}

func (c *cluster) fail(format string, args ...any) {
	if c.failure == "" {
		c.failure = fmt.Sprintf(format, args...)
	}
}

func (c *cluster) checkFailure() {
	c.t.Helper()
	c.mu.Lock()
	f := c.failure
	c.mu.Unlock()
	if f != "" {
		c.t.Fatal(f)
	}
}

func (c *cluster) cleanup() {
	for _, id := range c.ids() {
		c.crash(id)
	}
	c.mu.Lock()
	f := c.failure
	c.mu.Unlock()
	if f != "" {
		c.t.Error(f) // a violation found after the test's last check
	}
	c.t.Logf("%d nodes, %v, %d RPCs, %d bytes", c.n, time.Since(c.start).Round(time.Millisecond), c.net.RPCCount(), c.net.Bytes())
}

func (c *cluster) connect(id uint64) {
	c.mu.Lock()
	c.connected[id] = true
	c.mu.Unlock()
	c.net.Connect(id)
}

func (c *cluster) disconnect(id uint64) {
	c.mu.Lock()
	c.connected[id] = false
	c.mu.Unlock()
	c.net.Disconnect(id)
}

func (c *cluster) connectedCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, up := range c.connected {
		if up {
			n++
		}
	}
	return n
}

func (c *cluster) node(id uint64) *raft.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

// checkOneLeader waits for exactly one leader among connected nodes in the
// latest term that has one, and returns it.
func (c *cluster) checkOneLeader() uint64 {
	c.t.Helper()
	for range 10 {
		time.Sleep(time.Duration(450+rand.N(100)) * time.Millisecond)
		leaders := map[uint64][]uint64{}
		for _, id := range c.ids() {
			c.mu.Lock()
			up := c.connected[id]
			node := c.nodes[id]
			c.mu.Unlock()
			if !up || node == nil {
				continue
			}
			if term, isLeader := node.State(); isLeader {
				leaders[term] = append(leaders[term], id)
			}
		}
		var lastTerm uint64
		for term, ls := range leaders {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ls), ls)
			}
			lastTerm = max(lastTerm, term)
		}
		if len(leaders) > 0 {
			return leaders[lastTerm][0]
		}
	}
	c.t.Fatal("expected one leader, got none")
	return 0
}

// checkNoLeader fails if any connected node thinks it is leader.
func (c *cluster) checkNoLeader() {
	c.t.Helper()
	for _, id := range c.ids() {
		c.mu.Lock()
		up, node := c.connected[id], c.nodes[id]
		c.mu.Unlock()
		if up && node != nil {
			if _, isLeader := node.State(); isLeader {
				c.t.Fatalf("expected no leader among connected nodes, but %d claims to be", id)
			}
		}
	}
}

// checkTerms checks that all connected nodes agree on the term.
func (c *cluster) checkTerms() uint64 {
	c.t.Helper()
	var term uint64
	for _, id := range c.ids() {
		c.mu.Lock()
		up, node := c.connected[id], c.nodes[id]
		c.mu.Unlock()
		if !up || node == nil {
			continue
		}
		t, _ := node.State()
		if term == 0 {
			term = t
		} else if t != term {
			c.t.Fatalf("nodes disagree on term: %d vs %d", term, t)
		}
	}
	return term
}

// nCommitted returns how many nodes have applied index, and the command.
func (c *cluster) nCommitted(index uint64) (int, int) {
	c.t.Helper()
	c.checkFailure()
	c.mu.Lock()
	defer c.mu.Unlock()
	count, cmd := 0, noop-1
	for _, log := range c.applied {
		if v, ok := log[index]; ok {
			if count > 0 && v != cmd {
				c.t.Fatalf("committed values differ at index %d: %d vs %d", index, cmd, v)
			}
			count, cmd = count+1, v
		}
	}
	return count, cmd
}

// one submits cmd to a leader and waits until at least expected nodes have
// applied it, retrying with other leaders if retry is set. It returns the
// index the command was committed at.
func (c *cluster) one(cmd int, expected int, retry bool) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	next := 0
	for time.Now().Before(deadline) {
		var index uint64
		ok := false
		for range c.n {
			id := uint64(next%c.n + 1)
			next++
			c.mu.Lock()
			node, up := c.nodes[id], c.connected[id]
			c.mu.Unlock()
			if node == nil || !up {
				continue
			}
			if idx, _, isLeader := node.Start(encode(cmd)); isLeader {
				index, ok = idx, true
				break
			}
		}
		if ok {
			wait := time.Now().Add(2 * time.Second)
			for time.Now().Before(wait) {
				if n, got := c.nCommitted(index); n >= expected && got == cmd {
					return index
				}
				time.Sleep(20 * time.Millisecond)
			}
			if !retry {
				c.t.Fatalf("one(%d) failed to reach agreement", cmd)
			}
		} else {
			time.Sleep(50 * time.Millisecond)
		}
	}
	c.t.Fatalf("one(%d) failed to reach agreement", cmd)
	return 0
}

// wait waits for at least n nodes to apply index, giving up if the term
// moves past startTerm (a new leader may legitimately drop the entry).
func (c *cluster) wait(index uint64, n int, startTerm uint64) int {
	c.t.Helper()
	backoff := 10 * time.Millisecond
	for range 30 {
		if got, _ := c.nCommitted(index); got >= n {
			break
		}
		time.Sleep(backoff)
		backoff = min(backoff*2, time.Second)
		if startTerm != 0 {
			for _, node := range c.liveNodes() {
				if t, _ := node.State(); t > startTerm {
					return -1
				}
			}
		}
	}
	got, cmd := c.nCommitted(index)
	if got < n {
		c.t.Fatalf("only %d nodes committed index %d, want %d", got, index, n)
	}
	return cmd
}

func (c *cluster) liveNodes() []*raft.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*raft.Node, 0, len(c.nodes))
	for _, id := range slices.Sorted(maps.Keys(c.nodes)) {
		out = append(out, c.nodes[id])
	}
	return out
}

func encode(v int) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(v))
	return b
}

func decode(b []byte) int { return int(binary.BigEndian.Uint64(b)) }
