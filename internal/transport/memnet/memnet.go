// Package memnet is an in-process network for testing Raft. It can
// partition nodes, crash them, drop and delay messages, and reorder
// deliveries, all under test control. Every message is deep-copied through
// encoding/gob so nodes never share memory, just as on a real wire.
package memnet

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Iyad-Abdelkhalek/raftkv/internal/raft"
)

// ErrUnreachable is returned when a message is dropped or a peer is down.
var ErrUnreachable = errors.New("memnet: peer unreachable")

// Network connects a set of nodes.
type Network struct {
	mu        sync.Mutex
	handlers  map[uint64]raft.Handler
	connected map[uint64]bool
	group     map[uint64]int // nodes can only talk within the same group
	reliable  bool
	longDelay bool
	rpcs      atomic.Int64
	bytes     atomic.Int64
}

// New returns a reliable, fully connected network with no nodes.
func New() *Network {
	return &Network{
		handlers:  make(map[uint64]raft.Handler),
		connected: make(map[uint64]bool),
		group:     make(map[uint64]int),
		reliable:  true,
	}
}

// Register attaches a node's RPC handler and connects it.
func (n *Network) Register(id uint64, h raft.Handler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = h
	n.connected[id] = true
}

// Unregister detaches a node, as when it crashes. RPCs to it fail.
func (n *Network) Unregister(id uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.handlers, id)
}

// Connect and Disconnect control whether a node can send or receive.
func (n *Network) Connect(id uint64)    { n.setConnected(id, true) }
func (n *Network) Disconnect(id uint64) { n.setConnected(id, false) }

func (n *Network) setConnected(id uint64, v bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.connected[id] = v
}

// Partition splits the network: nodes in different groups cannot talk.
// Nodes not listed are placed in group 0.
func (n *Network) Partition(groups ...[]uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = make(map[uint64]int)
	for g, ids := range groups {
		for _, id := range ids {
			n.group[id] = g + 1
		}
	}
}

// Heal removes all partitions.
func (n *Network) Heal() { n.Partition() }

// SetReliable turns random message loss and delay off (true) or on (false).
func (n *Network) SetReliable(v bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.reliable = v
}

// SetLongDelays makes messages to unreachable peers time out slowly instead
// of failing fast, and occasionally delays deliveries for a long time, which
// reorders them.
func (n *Network) SetLongDelays(v bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.longDelay = v
}

// RPCCount returns the number of RPCs sent so far.
func (n *Network) RPCCount() int64 { return n.rpcs.Load() }

// Bytes returns the number of request bytes sent so far.
func (n *Network) Bytes() int64 { return n.bytes.Load() }

func (n *Network) canTalk(from, to uint64) bool {
	return n.connected[from] && n.connected[to] && n.group[from] == n.group[to]
}

// Transport returns the raft.Transport used by node id.
func (n *Network) Transport(id uint64) raft.Transport { return &transport{net: n, from: id} }

type transport struct {
	net  *Network
	from uint64
}

func (t *transport) RequestVote(ctx context.Context, to uint64, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return call(ctx, t.net, t.from, to, a, raft.Handler.HandleRequestVote)
}

func (t *transport) AppendEntries(ctx context.Context, to uint64, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	return call(ctx, t.net, t.from, to, a, raft.Handler.HandleAppendEntries)
}

func (t *transport) InstallSnapshot(ctx context.Context, to uint64, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	return call(ctx, t.net, t.from, to, a, raft.Handler.HandleInstallSnapshot)
}

func call[A, R any](ctx context.Context, n *Network, from, to uint64, args *A, handle func(raft.Handler, *A) *R) (*R, error) {
	n.rpcs.Add(1)
	req, size, err := clone(args)
	if err != nil {
		return nil, err
	}
	n.bytes.Add(int64(size))

	n.mu.Lock()
	reliable, longDelay := n.reliable, n.longDelay
	n.mu.Unlock()

	if !reliable {
		// Short random delay, and drop 10% of requests.
		if err := sleep(ctx, time.Duration(rand.N(27))*time.Millisecond); err != nil {
			return nil, err
		}
		if rand.N(1000) < 100 {
			return nil, ErrUnreachable
		}
	}

	n.mu.Lock()
	h, ok := n.handlers[to]
	ok = ok && n.canTalk(from, to)
	n.mu.Unlock()
	if !ok {
		// Simulate a lost message: either a quick failure or a long wait.
		d := time.Duration(rand.N(100)) * time.Millisecond
		if longDelay {
			d = time.Duration(rand.N(7000)) * time.Millisecond
		}
		_ = sleep(ctx, d)
		return nil, ErrUnreachable
	}

	if longDelay && rand.N(1000) < 50 {
		// Deliver this request very late, after the caller has given up and
		// newer requests have overtaken it. The receiver must cope with
		// stale, reordered messages.
		go func() {
			time.Sleep(time.Duration(200+rand.N(2000)) * time.Millisecond)
			n.mu.Lock()
			still := n.handlers[to] == h && n.canTalk(from, to)
			n.mu.Unlock()
			if still {
				handle(h, req)
			}
		}()
		<-ctx.Done()
		return nil, ctx.Err()
	}

	// Run the handler even if the caller gives up, as a real server would.
	type result struct {
		r   *R
		err error
	}
	done := make(chan result, 1)
	go func() {
		reply := handle(h, req)
		out, _, err := clone(reply)
		done <- result{out, err}
	}()

	var res result
	select {
	case res = <-done:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if res.err != nil {
		return nil, res.err
	}

	// The reply can be lost too, including when the receiver was
	// disconnected or crashed while handling the request.
	n.mu.Lock()
	ok = n.canTalk(from, to) && n.handlers[to] == h
	n.mu.Unlock()
	if !ok || (!reliable && rand.N(1000) < 100) {
		return nil, ErrUnreachable
	}
	if longDelay && rand.N(1000) < 50 {
		// Occasionally deliver a reply very late, reordering it.
		if err := sleep(ctx, time.Duration(200+rand.N(2000))*time.Millisecond); err != nil {
			return nil, err
		}
	}
	return res.r, nil
}

func clone[T any](v *T) (*T, int, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		return nil, 0, err
	}
	size := buf.Len()
	out := new(T)
	if err := gob.NewDecoder(&buf).Decode(out); err != nil {
		return nil, 0, err
	}
	return out, size, nil
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
