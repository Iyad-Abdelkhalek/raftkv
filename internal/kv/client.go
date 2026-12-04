package kv

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"
)

// Endpoint is one replica as seen by a client: a local *Server, or a
// network stub for a remote one.
type Endpoint interface {
	Do(ctx context.Context, op Op) (Result, error)
}

// Client issues requests to the cluster, finding and following the leader.
// A Client has at most one request in flight at a time (calls are
// serialised), which is what makes per-client deduplication sufficient.
// Use one Client per goroutine for concurrency.
type Client struct {
	mu       sync.Mutex
	ids      []uint64
	endpoint func(id uint64) Endpoint // nil result: unreachable
	id       uint64
	seq      uint64
	leader   uint64
	// Backoff between full rounds of failed attempts.
	Backoff time.Duration
	// AttemptTimeout bounds a single attempt against one replica, so an
	// unreachable replica cannot stall the client. Default 3s.
	AttemptTimeout time.Duration
}

// NewClient creates a client for the replicas with the given IDs.
// endpoint returns the Endpoint for a replica ID, or nil if unreachable.
func NewClient(ids []uint64, endpoint func(id uint64) Endpoint) *Client {
	id := rand.Uint64()
	for id == 0 {
		id = rand.Uint64()
	}
	return &Client{
		ids: ids, endpoint: endpoint, id: id, leader: ids[0],
		Backoff: 50 * time.Millisecond, AttemptTimeout: 3 * time.Second,
	}
}

// ID returns the client's unique ID.
func (c *Client) ID() uint64 { return c.id }

// Get returns the value of key and whether it exists.
func (c *Client) Get(ctx context.Context, key string) (string, bool, error) {
	r, err := c.Do(ctx, Op{Type: OpGet, Key: key})
	return r.Value, r.Found, err
}

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key, value string) error {
	_, err := c.Do(ctx, Op{Type: OpPut, Key: key, Value: value})
	return err
}

// Append appends value to key's value.
func (c *Client) Append(ctx context.Context, key, value string) error {
	_, err := c.Do(ctx, Op{Type: OpAppend, Key: key, Value: value})
	return err
}

// Delete removes key and reports whether it existed.
func (c *Client) Delete(ctx context.Context, key string) (bool, error) {
	r, err := c.Do(ctx, Op{Type: OpDelete, Key: key})
	return r.Found, err
}

// Do runs op to completion, retrying across replicas until it succeeds or
// ctx ends. The op is assigned this client's ID and next sequence number,
// and keeps them across retries so it is applied at most once.
func (c *Client) Do(ctx context.Context, op Op) (Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	op.ClientID, op.Seq = c.id, c.seq

	tried := 0
	for {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		target := c.leader
		c.leader = c.next(target)
		if ep := c.endpoint(target); ep != nil {
			actx, cancel := context.WithTimeout(ctx, c.AttemptTimeout)
			res, err := ep.Do(actx, op)
			cancel()
			if err == nil {
				c.leader = target
				return res, nil
			}
			var nl *NotLeaderError
			if errors.As(err, &nl) && nl.LeaderID != 0 && nl.LeaderID != target && c.known(nl.LeaderID) {
				c.leader = nl.LeaderID // follow the hint
			}
		}
		// Back off after every len(ids) failed attempts, so stale leader
		// hints cannot make the client spin.
		tried++
		if tried%len(c.ids) == 0 {
			select {
			case <-time.After(c.Backoff):
			case <-ctx.Done():
				return Result{}, ctx.Err()
			}
		}
	}
}

func (c *Client) known(id uint64) bool {
	for _, x := range c.ids {
		if x == id {
			return true
		}
	}
	return false
}

func (c *Client) next(id uint64) uint64 {
	for i, x := range c.ids {
		if x == id {
			return c.ids[(i+1)%len(c.ids)]
		}
	}
	return c.ids[0]
}
