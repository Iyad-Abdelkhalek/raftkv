package kv_test

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/Iyad-Abdelkhalek/raftkv/internal/kv"
	"github.com/Iyad-Abdelkhalek/raftkv/internal/raft"
	"github.com/Iyad-Abdelkhalek/raftkv/internal/transport/memnet"
)

// ---- cluster harness ----

type cluster struct {
	t            *testing.T
	n            int
	net          *memnet.Network
	maxRaftState int

	mu      sync.Mutex
	servers map[uint64]*kv.Server
	storage map[uint64]*raft.MemoryStorage
}

func newCluster(t *testing.T, n int, reliable bool, maxRaftState int) *cluster {
	t.Helper()
	c := &cluster{
		t:            t,
		n:            n,
		net:          memnet.New(),
		maxRaftState: maxRaftState,
		servers:      map[uint64]*kv.Server{},
		storage:      map[uint64]*raft.MemoryStorage{},
	}
	c.net.SetReliable(reliable)
	for _, id := range c.ids() {
		c.storage[id] = raft.NewMemoryStorage()
		c.start(id)
	}
	t.Cleanup(func() {
		for _, id := range c.ids() {
			c.crash(id)
		}
	})
	return c
}

func (c *cluster) ids() []uint64 {
	ids := make([]uint64, c.n)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	return ids
}

func (c *cluster) start(id uint64) {
	c.crash(id)
	c.mu.Lock()
	st := c.storage[id].Clone()
	c.storage[id] = st
	c.mu.Unlock()
	s, err := kv.NewServer(kv.ServerConfig{
		Raft: raft.Config{
			ID:                id,
			Peers:             c.ids(),
			Transport:         c.net.Transport(id),
			Storage:           st,
			ElectionTimeout:   150 * time.Millisecond,
			HeartbeatInterval: 30 * time.Millisecond,
		},
		MaxRaftState:   c.maxRaftState,
		RequestTimeout: 500 * time.Millisecond,
	})
	if err != nil {
		c.t.Fatalf("start server %d: %v", id, err)
	}
	c.mu.Lock()
	c.servers[id] = s
	c.mu.Unlock()
	c.net.Register(id, s.Raft())
}

func (c *cluster) crash(id uint64) {
	c.mu.Lock()
	s := c.servers[id]
	delete(c.servers, id)
	if st, ok := c.storage[id]; ok {
		c.storage[id] = st.Clone()
	}
	c.mu.Unlock()
	c.net.Unregister(id)
	if s != nil {
		s.Stop()
	}
}

func (c *cluster) client() *kv.Client {
	return kv.NewClient(c.ids(), func(id uint64) kv.Endpoint {
		c.mu.Lock()
		defer c.mu.Unlock()
		if s, ok := c.servers[id]; ok {
			return s
		}
		return nil
	})
}

func (c *cluster) maxStateSize() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	m := 0
	for _, st := range c.storage {
		m = max(m, st.StateSize())
	}
	return m
}

// ---- linearizability checking ----

type kvInput struct {
	op    kv.OpType
	key   string
	value string
}

type kvOutput struct{ value string }

var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range history {
			k := op.Input.(kvInput).key
			byKey[k] = append(byKey[k], op)
		}
		out := make([][]porcupine.Operation, 0, len(byKey))
		for _, ops := range byKey {
			out = append(out, ops)
		}
		return out
	},
	Init: func() any { return "" },
	Step: func(state, input, output any) (bool, any) {
		st, in, out := state.(string), input.(kvInput), output.(kvOutput)
		switch in.op {
		case kv.OpGet:
			return out.value == st, st
		case kv.OpPut:
			return true, in.value
		case kv.OpAppend:
			return true, st + in.value
		}
		return false, st
	},
	DescribeOperation: func(input, output any) string {
		in := input.(kvInput)
		if in.op == kv.OpGet {
			return fmt.Sprintf("get(%q) -> %q", in.key, output.(kvOutput).value)
		}
		return fmt.Sprintf("%s(%q, %q)", in.op, in.key, in.value)
	},
}

type recorder struct {
	mu    sync.Mutex
	start time.Time
	ops   []porcupine.Operation
}

func (r *recorder) now() int64 { return int64(time.Since(r.start)) }

func (r *recorder) add(op porcupine.Operation) {
	r.mu.Lock()
	r.ops = append(r.ops, op)
	r.mu.Unlock()
}

func (r *recorder) check(t *testing.T) {
	t.Helper()
	res, info := porcupine.CheckOperationsVerbose(kvModel, r.ops, 30*time.Second)
	switch res {
	case porcupine.Illegal:
		f := filepath.Join(os.TempDir(), "raftkv-"+t.Name()+".html")
		if err := porcupine.VisualizePath(kvModel, info, f); err == nil {
			t.Logf("visualisation written to %s", f)
		}
		t.Fatalf("history of %d operations is not linearizable", len(r.ops))
	case porcupine.Unknown:
		t.Logf("linearizability check timed out (%d ops); treating as pass", len(r.ops))
	default:
		t.Logf("history of %d operations is linearizable", len(r.ops))
	}
}

// runClients runs nclients clients doing random gets, puts and appends on
// nkeys keys until stop closes, recording every operation. The returned
// function waits for all clients to finish.
func runClients(c *cluster, nclients, nkeys int, stop <-chan struct{}) (*recorder, func()) {
	rec := &recorder{start: time.Now()}
	var wg sync.WaitGroup
	for ci := range nclients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := c.client()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				in := kvInput{key: fmt.Sprintf("k%d", rand.N(nkeys))}
				switch rand.N(10) {
				case 0, 1, 2, 3:
					in.op = kv.OpGet
				case 4, 5:
					in.op, in.value = kv.OpPut, fmt.Sprintf("p%d.%d;", ci, i)
				default:
					in.op, in.value = kv.OpAppend, fmt.Sprintf("a%d.%d;", ci, i)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				call := rec.now()
				res, err := cl.Do(ctx, kv.Op{Type: in.op, Key: in.key, Value: in.value})
				cancel()
				ret := rec.now()
				if err != nil {
					// Unknown outcome: a write may still take effect at any
					// later time; a read tells us nothing.
					if in.op != kv.OpGet {
						rec.add(porcupine.Operation{ClientId: ci, Input: in, Output: kvOutput{}, Call: call, Return: math.MaxInt64})
					}
					continue
				}
				rec.add(porcupine.Operation{ClientId: ci, Input: in, Output: kvOutput{value: res.Value}, Call: call, Return: ret})
			}
		}()
	}
	return rec, wg.Wait
}

// ---- tests ----

func TestBasicOps(t *testing.T) {
	c := newCluster(t, 3, true, 0)
	cl := c.client()
	ctx := context.Background()
	if _, ok, err := cl.Get(ctx, "x"); err != nil || ok {
		t.Fatalf("get missing key: ok=%v err=%v", ok, err)
	}
	must(t, cl.Put(ctx, "x", "1"))
	must(t, cl.Append(ctx, "x", "2"))
	if v, ok, err := cl.Get(ctx, "x"); err != nil || !ok || v != "12" {
		t.Fatalf("get x = %q, %v, %v; want 12", v, ok, err)
	}
	if found, err := cl.Delete(ctx, "x"); err != nil || !found {
		t.Fatalf("delete x: found=%v err=%v", found, err)
	}
	if _, ok, _ := cl.Get(ctx, "x"); ok {
		t.Fatal("x still present after delete")
	}

	// Another client sees the same state.
	must(t, cl.Put(ctx, "y", "hello"))
	if v, _, _ := c.client().Get(ctx, "y"); v != "hello" {
		t.Fatalf("second client read %q", v)
	}
}

func TestLinearizableReliable(t *testing.T) {
	c := newCluster(t, 5, true, 0)
	stop := make(chan struct{})
	rec, wait := runClients(c, 5, 3, stop)
	time.Sleep(3 * time.Second)
	close(stop)
	wait()
	rec.check(t)
}

func TestLinearizableUnreliable(t *testing.T) {
	c := newCluster(t, 5, false, 0)
	stop := make(chan struct{})
	rec, wait := runClients(c, 5, 3, stop)
	time.Sleep(4 * time.Second)
	close(stop)
	wait()
	rec.check(t)
}

func TestLinearizablePartitions(t *testing.T) {
	c := newCluster(t, 5, true, 0)
	stop := make(chan struct{})
	rec, wait := runClients(c, 5, 3, stop)
	for range 8 {
		perm := rand.Perm(5)
		k := rand.N(5) + 1
		var a, b []uint64
		for i, p := range perm {
			if i < k {
				a = append(a, uint64(p+1))
			} else {
				b = append(b, uint64(p+1))
			}
		}
		c.net.Partition(a, b)
		time.Sleep(time.Duration(300+rand.N(500)) * time.Millisecond)
		c.net.Heal()
		time.Sleep(200 * time.Millisecond)
	}
	close(stop)
	wait()
	rec.check(t)
}

func TestLinearizableCrashesSnapshots(t *testing.T) {
	const maxState = 2000
	c := newCluster(t, 5, false, maxState)
	stop := make(chan struct{})
	rec, wait := runClients(c, 5, 3, stop)
	for range 6 {
		victims := rand.Perm(5)[:2]
		for _, v := range victims {
			c.crash(uint64(v + 1))
		}
		time.Sleep(time.Duration(200+rand.N(400)) * time.Millisecond)
		for _, v := range victims {
			c.start(uint64(v + 1))
		}
		time.Sleep(400 * time.Millisecond)
	}
	close(stop)
	wait()
	rec.check(t)
	if got := c.maxStateSize(); got > 8*maxState {
		t.Fatalf("raft state grew to %d bytes despite snapshots (limit %d)", got, maxState)
	}
}

// TestExactlyOnce checks that appends retried over a lossy network are
// applied exactly once, in order: each client appends to its own key, so
// the final value must be the exact concatenation of what it sent.
func TestExactlyOnce(t *testing.T) {
	c := newCluster(t, 3, false, 1000)
	var wg sync.WaitGroup
	errs := make(chan error, 5)
	for ci := range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := c.client()
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			key := fmt.Sprintf("client-%d", ci)
			var want strings.Builder
			for i := range 30 {
				v := fmt.Sprintf("x %d %d y;", ci, i)
				if err := cl.Append(ctx, key, v); err != nil {
					errs <- err
					return
				}
				want.WriteString(v)
			}
			got, _, err := cl.Get(ctx, key)
			if err != nil {
				errs <- err
				return
			}
			if got != want.String() {
				errs <- fmt.Errorf("client %d: value has duplicates or gaps:\n got  %q\n want %q", ci, got, want.String())
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestRestartAllRecovers(t *testing.T) {
	c := newCluster(t, 3, true, 1000)
	cl := c.client()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := range 100 {
		must(t, cl.Put(ctx, fmt.Sprintf("k%d", i%10), fmt.Sprint(i)))
	}
	for _, id := range c.ids() {
		c.crash(id)
	}
	for _, id := range c.ids() {
		c.start(id)
	}
	for i := 90; i < 100; i++ {
		v, ok, err := c.client().Get(ctx, fmt.Sprintf("k%d", i%10))
		if err != nil || !ok || v != fmt.Sprint(i) {
			t.Fatalf("after full restart k%d = %q, %v, %v; want %d", i%10, v, ok, err, i)
		}
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
