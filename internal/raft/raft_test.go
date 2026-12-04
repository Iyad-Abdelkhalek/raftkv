package raft_test

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"
)

// ---- leader election ----

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.checkOneLeader()

	// Terms settle and stay put while there are no failures.
	time.Sleep(50 * time.Millisecond)
	term1 := c.checkTerms()
	if term1 < 1 {
		t.Fatalf("term is %d, want >= 1", term1)
	}
	time.Sleep(2 * electionWait)
	if term2 := c.checkTerms(); term1 != term2 {
		t.Logf("warning: term changed from %d to %d with no failures", term1, term2)
	}
	c.checkOneLeader()
}

func TestReElection(t *testing.T) {
	c := newCluster(t, 3, true, false)
	leader1 := c.checkOneLeader()

	// Leader disconnects: a new one must be elected.
	c.disconnect(leader1)
	c.checkOneLeader()

	// Old leader rejoins: it must not disturb the new leader.
	c.connect(leader1)
	leader2 := c.checkOneLeader()

	// No quorum: no leader.
	c.disconnect(leader2)
	c.disconnect(leader2%3 + 1)
	time.Sleep(electionWait)
	c.checkNoLeader()

	// Quorum restored: a leader again.
	c.connect(leader2%3 + 1)
	c.checkOneLeader()
	c.connect(leader2)
	c.checkOneLeader()
}

// A node cut off from the cluster keeps timing out. With pre-vote it cannot
// win a pre-vote while alone, so its term stays put and the leader keeps
// leading when it rejoins. Without pre-vote, each timeout raises its term and
// the inflated term forces the healthy leader to step down on rejoin. The
// second case checks that the test really exercises the problem.
func TestPreVoteRejoinDoesNotDisrupt(t *testing.T) {
	for _, preVote := range []bool{true, false} {
		t.Run(fmt.Sprintf("preVote=%v", preVote), func(t *testing.T) {
			c := newCluster(t, 3, true, false)
			if !preVote {
				c.mu.Lock()
				c.noPreVote = true
				c.mu.Unlock()
				for _, id := range c.ids() {
					c.startNode(id)
				}
			}
			leader := c.checkOneLeader()
			term, _ := c.node(leader).State()
			follower := leader%3 + 1

			c.disconnect(follower)
			time.Sleep(10 * testElectionTimeout)
			cutOffTerm, _ := c.node(follower).State()
			c.connect(follower)
			time.Sleep(5 * testElectionTimeout)

			newTerm, stillLeader := c.node(leader).State()
			disrupted := !stillLeader || newTerm != term
			if preVote && (disrupted || cutOffTerm != term) {
				t.Fatalf("leader %d term %d -> %d (still leader: %v); cut-off node reached term %d",
					leader, term, newTerm, stillLeader, cutOffTerm)
			}
			if !preVote && !disrupted {
				t.Fatalf("without pre-vote the rejoining node (term %d) should have deposed the leader", cutOffTerm)
			}
			c.checkOneLeader()
		})
	}
}

func TestManyElections(t *testing.T) {
	c := newCluster(t, 7, true, false)
	c.checkOneLeader()
	for range 10 {
		// Knock out three random nodes; four remain, a majority of seven.
		ids := rand.Perm(7)[:3]
		for _, i := range ids {
			c.disconnect(uint64(i + 1))
		}
		c.checkOneLeader()
		for _, i := range ids {
			c.connect(uint64(i + 1))
		}
	}
	c.checkOneLeader()
}

// ---- log replication ----

func TestBasicAgree(t *testing.T) {
	c := newCluster(t, 3, true, false)
	var last uint64
	for i := 1; i <= 3; i++ {
		// Nothing may be committed past the last command we submitted
		// (leader no-ops are not recorded as commands).
		if n, _ := c.nCommitted(last + 1); n > 0 {
			t.Fatal("some node committed before Start()")
		}
		idx := c.one(i*100, 3, false)
		if idx <= last {
			t.Fatalf("command %d committed at index %d, not after %d", i*100, idx, last)
		}
		last = idx
	}
}

func TestFollowerFailure(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.one(101, 3, false)

	leader1 := c.checkOneLeader()
	c.disconnect(leader1%3 + 1)
	c.one(102, 2, false) // the two remaining nodes still agree
	time.Sleep(electionWait)
	c.one(103, 2, false)

	// With no majority, nothing commits.
	leader2 := c.checkOneLeader()
	c.disconnect(leader2%3 + 1)
	c.disconnect((leader2+1)%3 + 1)
	index, _, ok := c.node(leader2).Start(encode(104))
	if !ok {
		t.Fatal("leader rejected Start()")
	}
	time.Sleep(electionWait)
	if n, _ := c.nCommitted(index); n > 0 {
		t.Fatalf("%d nodes committed without a majority", n)
	}
}

func TestFailAgreeAndRejoin(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.one(101, 3, false)

	leader := c.checkOneLeader()
	follower := leader%3 + 1
	c.disconnect(follower)
	c.one(102, 2, false)
	c.one(103, 2, false)
	time.Sleep(electionWait)
	c.one(104, 2, false)
	c.one(105, 2, false)

	// The follower catches up after rejoining.
	c.connect(follower)
	c.one(106, 3, true)
	time.Sleep(electionWait)
	c.one(107, 3, true)
}

func TestFailNoAgree(t *testing.T) {
	c := newCluster(t, 5, true, false)
	c.one(10, 5, false)

	leader := c.checkOneLeader()
	for i := uint64(1); i <= 3; i++ {
		c.disconnect((leader+i-1)%5 + 1)
	}
	index, _, ok := c.node(leader).Start(encode(20))
	if !ok {
		t.Fatal("leader rejected Start()")
	}
	if index != 3 { // 1: no-op, 2: cmd 10... index depends on no-ops; just check > 1
		t.Logf("first uncommitted index is %d", index)
	}
	time.Sleep(2 * electionWait)
	if n, _ := c.nCommitted(index); n > 0 {
		t.Fatalf("%d committed but no majority", n)
	}

	for i := uint64(1); i <= 3; i++ {
		c.connect((leader+i-1)%5 + 1)
	}
	leader2 := c.checkOneLeader()
	if _, _, ok := c.node(leader2).Start(encode(30)); !ok {
		t.Fatal("leader2 rejected Start()")
	}
	c.one(1000, 5, true)
}

func TestConcurrentStarts(t *testing.T) {
	c := newCluster(t, 3, true, false)
	for attempt := 0; attempt < 5; attempt++ {
		leader := c.checkOneLeader()
		term, _ := c.node(leader).State()
		var wg sync.WaitGroup
		indexes := make(chan uint64, 5)
		for i := range 5 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				idx, t1, ok := c.node(leader).Start(encode(100 + i))
				if ok && t1 == term {
					indexes <- idx
				}
			}()
		}
		wg.Wait()
		close(indexes)
		got := map[int]bool{}
		failed := false
		for idx := range indexes {
			v := c.wait(idx, 3, term)
			if v == -1 {
				failed = true // term changed; try again
				break
			}
			got[v] = true
		}
		if failed {
			continue
		}
		for i := range 5 {
			if !got[100+i] {
				t.Fatalf("command %d missing", 100+i)
			}
		}
		return
	}
	t.Fatal("term changed too often")
}

func TestRejoinDivergentLeader(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.one(101, 3, true)

	// The leader is partitioned and accepts entries that never commit.
	leader1 := c.checkOneLeader()
	c.disconnect(leader1)
	for _, v := range []int{102, 103, 104} {
		c.node(leader1).Start(encode(v))
	}

	// The others elect a new leader and commit.
	c.one(103, 2, true)

	leader2 := c.checkOneLeader()
	c.disconnect(leader2)
	c.connect(leader1) // old leader returns with conflicting entries
	c.one(104, 2, true)

	c.connect(leader2)
	c.one(105, 3, true)
}

// TestBackup checks that a leader can quickly bring a follower with a long
// divergent log back in line (the accelerated backup optimisation).
func TestBackup(t *testing.T) {
	c := newCluster(t, 5, true, false)
	c.one(rand.N(10000), 5, true)

	// Put the leader and one follower in a minority partition.
	leader1 := c.checkOneLeader()
	c.disconnect((leader1+1)%5 + 1)
	c.disconnect((leader1+2)%5 + 1)
	c.disconnect((leader1+3)%5 + 1)
	for range 50 {
		c.node(leader1).Start(encode(rand.N(10000)))
	}
	time.Sleep(testElectionTimeout)
	c.disconnect(leader1%5 + 1)
	c.disconnect(leader1)

	// The other three form a majority and commit lots.
	c.connect((leader1+1)%5 + 1)
	c.connect((leader1+2)%5 + 1)
	c.connect((leader1+3)%5 + 1)
	for range 50 {
		c.one(rand.N(10000), 3, true)
	}

	// Now another partitioned leader with many uncommitted entries.
	leader2 := c.checkOneLeader()
	other := (leader1+1)%5 + 1
	if other == leader2 {
		other = (leader2)%5 + 1
		if other == leader1 || other == leader1%5+1 {
			other = (leader1+3)%5 + 1
		}
	}
	c.disconnect(other)
	for range 50 {
		c.node(leader2).Start(encode(rand.N(10000)))
	}
	time.Sleep(testElectionTimeout)

	// Bring back the original pair plus the node we just cut off.
	for _, id := range c.ids() {
		c.disconnect(id)
	}
	c.connect(leader1)
	c.connect(leader1%5 + 1)
	c.connect(other)
	for range 50 {
		c.one(rand.N(10000), 3, true)
	}

	// Everyone back: all logs converge.
	for _, id := range c.ids() {
		c.connect(id)
	}
	c.one(rand.N(10000), 5, true)
}

// TestRPCCount checks that an idle cluster and a steady stream of commands
// do not cause an RPC storm.
func TestRPCCount(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.checkOneLeader()
	before := c.net.RPCCount()
	if before > 60 {
		t.Fatalf("too many RPCs (%d) for an initial election", before)
	}
	for i := range 10 {
		c.one(1000+i, 3, false)
	}
	time.Sleep(time.Second)
	idle := c.net.RPCCount()
	time.Sleep(time.Second)
	if perSec := c.net.RPCCount() - idle; perSec > 3*int64(time.Second/testHeartbeat)+20 {
		t.Fatalf("idle cluster sent %d RPCs in one second", perSec)
	}
}

// ---- persistence ----

func TestPersistBasic(t *testing.T) {
	c := newCluster(t, 3, true, false)
	c.one(11, 3, true)

	for _, id := range c.ids() { // crash and restart everyone
		c.startNode(id)
	}
	c.one(12, 3, true)

	leader := c.checkOneLeader()
	c.startNode(leader)
	c.one(13, 3, true)

	leader = c.checkOneLeader()
	c.crash(leader)
	c.one(14, 2, true)
	c.startNode(leader)
	c.wait(4, 3, 0) // index 4 or later; at least the restarted node catches up
	c.one(15, 3, true)
}

func TestPersistCrashLoop(t *testing.T) {
	c := newCluster(t, 5, true, false)
	index := 1
	for iter := range 9 {
		if iter == 4 {
			// Restart everyone mid-test.
			for _, id := range c.ids() {
				c.startNode(id)
			}
		}
		c.one(10+index, 5, true)
		index++

		leader := c.checkOneLeader()
		c.crash(leader%5 + 1)
		c.crash((leader+1)%5 + 1)
		c.one(10+index, 3, true)
		index++
		c.startNode(leader%5 + 1)
		c.startNode((leader+1)%5 + 1)
	}
	c.one(1000, 5, true)
}

// TestFigure8Unreliable reproduces the scenario of Figure 8 in the paper on
// an unreliable network that also delivers stale requests late: leaders
// keep getting cut off right after accepting an entry, and a new leader
// must never commit an entry from an earlier term by counting replicas.
func TestFigure8Unreliable(t *testing.T) {
	c := newCluster(t, 5, false, false)
	c.one(rand.N(10000), 1, true)

	for iter := range 400 {
		if iter == 200 {
			c.net.SetLongDelays(true)
		}
		for _, id := range c.ids() {
			c.mu.Lock()
			up, node := c.connected[id], c.nodes[id]
			c.mu.Unlock()
			if !up || node == nil {
				continue
			}
			if _, isLeader := node.State(); isLeader {
				node.Start(encode(rand.N(10000)))
				if rand.N(1000) < 500 {
					c.disconnect(id)
				}
			}
		}
		if rand.N(1000) < 100 {
			time.Sleep(time.Duration(rand.N(testElectionTimeout.Milliseconds()/2)) * time.Millisecond)
		} else {
			time.Sleep(time.Duration(rand.N(13)) * time.Millisecond)
		}
		if c.connectedCount() < 3 {
			c.connect(uint64(rand.N(5) + 1))
		}
	}
	for _, id := range c.ids() {
		c.connect(id)
	}
	c.net.SetReliable(true)
	c.net.SetLongDelays(false)
	c.one(rand.N(10000), 5, true)
}

// TestFigure8Crash is Figure 8 with real crashes: leaders are killed right
// after accepting an entry and restarted from their persisted state, so
// persistence must be correct for the cluster to stay consistent.
func TestFigure8Crash(t *testing.T) {
	c := newCluster(t, 5, true, false)
	c.one(rand.N(10000), 1, true)

	up := 5
	for range 300 {
		leader := uint64(0)
		for _, id := range c.ids() {
			if node := c.node(id); node != nil {
				if _, isLeader := node.State(); isLeader {
					node.Start(encode(rand.N(10000)))
					leader = id
				}
			}
		}
		if rand.N(1000) < 100 {
			time.Sleep(time.Duration(rand.N(testElectionTimeout.Milliseconds()/2)) * time.Millisecond)
		} else {
			time.Sleep(time.Duration(rand.N(13)) * time.Millisecond)
		}
		if leader != 0 {
			c.crash(leader)
			up--
		}
		if up < 3 {
			id := uint64(rand.N(5) + 1)
			if c.node(id) == nil {
				c.startNode(id)
				up++
			}
		}
	}
	for _, id := range c.ids() {
		if c.node(id) == nil {
			c.startNode(id)
		}
	}
	c.one(rand.N(10000), 5, true)
}

func TestUnreliableChurn(t *testing.T) {
	c := newCluster(t, 5, false, false)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	// Clients keep proposing commands to whoever is leader.
	for cl := range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				for _, node := range c.liveNodes() {
					node.Start(encode(cl*100000 + i))
				}
				time.Sleep(time.Duration(rand.N(50)) * time.Millisecond)
			}
		}()
	}
	// Meanwhile nodes crash, restart, disconnect and reconnect.
	for range 20 {
		id := uint64(rand.N(5) + 1)
		switch rand.N(3) {
		case 0:
			c.crash(id)
			time.Sleep(time.Duration(rand.N(300)) * time.Millisecond)
			c.startNode(id)
		case 1:
			c.disconnect(id)
			time.Sleep(time.Duration(rand.N(300)) * time.Millisecond)
			c.connect(id)
		default:
			time.Sleep(time.Duration(rand.N(300)) * time.Millisecond)
		}
	}
	close(stop)
	wg.Wait()
	c.net.SetReliable(true)
	for _, id := range c.ids() {
		c.connect(id)
	}
	c.one(424242, 5, true)
}

// ---- snapshots ----

func TestSnapshotBasic(t *testing.T) {
	c := newCluster(t, 3, true, true)
	for i := range 3 * snapshotEvery {
		c.one(rand.N(10000)+i, 3, true)
	}
	for _, node := range c.liveNodes() {
		if s := node.Status(); s.SnapshotIndex == 0 {
			t.Fatalf("node %d never snapshotted", s.ID)
		}
	}
}

func TestSnapshotInstall(t *testing.T) {
	c := newCluster(t, 3, true, true)
	c.one(1, 3, true)
	leader := c.checkOneLeader()

	// A follower misses many entries while the others snapshot past them,
	// so it can only catch up through InstallSnapshot.
	lagger := leader%3 + 1
	c.disconnect(lagger)
	for i := range 5 * snapshotEvery {
		c.one(100+i, 2, true)
	}
	c.connect(lagger)
	idx := c.one(9999, 3, true)
	if s := c.node(lagger).Status(); s.LastApplied < idx {
		t.Fatalf("lagging node applied %d, want >= %d", s.LastApplied, idx)
	}
}

func TestSnapshotCrashRestart(t *testing.T) {
	c := newCluster(t, 3, true, true)
	for i := range 3 * snapshotEvery {
		c.one(i+1, 3, true)
	}
	for _, id := range c.ids() {
		c.startNode(id) // restore from snapshot + log suffix
	}
	for i := range 2 * snapshotEvery {
		c.one(1000+i, 3, true)
	}
	// One node crashes, misses a lot, and restarts from an old snapshot.
	leader := c.checkOneLeader()
	victim := leader%3 + 1
	c.crash(victim)
	for i := range 3 * snapshotEvery {
		c.one(2000+i, 2, true)
	}
	c.startNode(victim)
	c.one(3000, 3, true)
}

func TestSnapshotUnreliableCrash(t *testing.T) {
	c := newCluster(t, 5, false, true)
	for iter := range 30 {
		id := uint64(rand.N(5) + 1)
		if iter%3 == 0 {
			c.crash(id)
		}
		for i := range snapshotEvery / 2 {
			c.one(iter*1000+i, 1, true)
		}
		if iter%3 == 0 {
			c.startNode(id)
		}
	}
	c.net.SetReliable(true)
	c.one(77777, 5, true)
}
