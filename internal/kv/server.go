package kv

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Iyad-Abdelkhalek/raftkv/internal/raft"
)

// ErrTimeout means the outcome of a request is unknown: it may or may not
// have been applied. Clients retry with the same sequence number, which is
// safe because of deduplication.
var ErrTimeout = errors.New("kv: request timed out")

// ErrStopped is returned after the server has been stopped.
var ErrStopped = errors.New("kv: server stopped")

// NotLeaderError means this server cannot serve the request. LeaderID is a
// hint (possibly stale, possibly raft.None) for where to retry.
type NotLeaderError struct{ LeaderID uint64 }

func (e *NotLeaderError) Error() string {
	return fmt.Sprintf("kv: not the leader (leader hint %d)", e.LeaderID)
}

// ServerConfig configures a Server.
type ServerConfig struct {
	Raft raft.Config // ApplyCh is set by NewServer
	// MaxRaftState is the persisted Raft state size, in bytes, at which the
	// server snapshots and compacts the log. 0 disables snapshots.
	MaxRaftState int
	// RequestTimeout bounds how long Do waits for a commit. Default 1s.
	RequestTimeout time.Duration
	Logger         *slog.Logger
}

// Server is one replica of the key-value store.
type Server struct {
	mu          sync.Mutex
	node        *raft.Node
	sm          *StateMachine
	lastApplied uint64
	waiters     map[uint64]chan applied
	cfg         ServerConfig
	applyCh     chan raft.ApplyMsg
	stopped     chan struct{}
	done        chan struct{}
	log         *slog.Logger
}

type applied struct {
	term uint64
	res  Result
}

// NewServer starts a replica.
func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	s := &Server{
		sm:      NewStateMachine(),
		waiters: map[uint64]chan applied{},
		cfg:     cfg,
		applyCh: make(chan raft.ApplyMsg, 64),
		stopped: make(chan struct{}),
		done:    make(chan struct{}),
		log:     cfg.Logger.With("node", cfg.Raft.ID),
	}
	rc := cfg.Raft
	rc.ApplyCh = s.applyCh
	if rc.Logger == nil {
		rc.Logger = cfg.Logger
	}
	node, err := raft.NewNode(rc)
	if err != nil {
		return nil, err
	}
	s.node = node
	go s.applyLoop()
	return s, nil
}

// Raft returns the underlying Raft node (for RPC dispatch and metrics).
func (s *Server) Raft() *raft.Node { return s.node }

// Do submits op and waits for it to be applied.
func (s *Server) Do(ctx context.Context, op Op) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.RequestTimeout)
	defer cancel()

	s.mu.Lock()
	select {
	case <-s.stopped:
		s.mu.Unlock()
		return Result{}, ErrStopped
	default:
	}
	// Holding s.mu across Start means the apply loop cannot apply this
	// index before the waiter is registered.
	index, term, isLeader := s.node.Start(EncodeOp(op))
	if !isLeader {
		s.mu.Unlock()
		return Result{}, &NotLeaderError{LeaderID: s.node.LeaderID()}
	}
	ch := make(chan applied, 1)
	if old, ok := s.waiters[index]; ok {
		// A previous leader term used this index; that request lost.
		old <- applied{term: 0}
	}
	s.waiters[index] = ch
	s.mu.Unlock()

	select {
	case a := <-ch:
		if a.term != term {
			// A different entry was committed at our index: we lost
			// leadership before our entry committed.
			return Result{}, &NotLeaderError{LeaderID: s.node.LeaderID()}
		}
		return a.res, nil
	case <-ctx.Done():
		s.mu.Lock()
		if s.waiters[index] == ch {
			delete(s.waiters, index)
		}
		s.mu.Unlock()
		return Result{}, ErrTimeout
	case <-s.stopped:
		return Result{}, ErrStopped
	}
}

func (s *Server) applyLoop() {
	defer close(s.done)
	for {
		var m raft.ApplyMsg
		select {
		case m = <-s.applyCh:
		case <-s.stopped:
			return
		}
		s.mu.Lock()
		switch {
		case m.SnapshotValid:
			if m.SnapshotIndex > s.lastApplied {
				if err := s.sm.Restore(m.Snapshot); err != nil {
					s.mu.Unlock()
					panic(err) // replicas would diverge; cannot continue
				}
				s.lastApplied = m.SnapshotIndex
				// Requests at or below the snapshot have an unknown
				// outcome from this server's point of view.
				for idx, ch := range s.waiters {
					if idx <= m.SnapshotIndex {
						ch <- applied{term: 0}
						delete(s.waiters, idx)
					}
				}
			}
		case m.CommandValid:
			if m.CommandIndex <= s.lastApplied {
				break
			}
			s.lastApplied = m.CommandIndex
			var res Result
			if len(m.Command) > 0 { // empty commands are leader no-ops
				op, err := DecodeOp(m.Command)
				if err != nil {
					s.mu.Unlock()
					panic(fmt.Sprintf("kv: index %d: %v", m.CommandIndex, err))
				}
				res = s.sm.Apply(op)
			}
			if ch, ok := s.waiters[m.CommandIndex]; ok {
				ch <- applied{term: m.CommandTerm, res: res}
				delete(s.waiters, m.CommandIndex)
			}
			if s.cfg.MaxRaftState > 0 && s.cfg.Raft.Storage.StateSize() >= s.cfg.MaxRaftState {
				s.node.Snapshot(m.CommandIndex, s.sm.Snapshot())
			}
		}
		s.mu.Unlock()
	}
}

// Stop shuts the server and its Raft node down.
func (s *Server) Stop() {
	s.mu.Lock()
	select {
	case <-s.stopped:
		s.mu.Unlock()
		return
	default:
	}
	close(s.stopped)
	s.mu.Unlock()
	s.node.Stop()
	<-s.done
}
