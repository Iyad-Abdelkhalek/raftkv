// Package grpcnet carries Raft and client traffic over gRPC.
package grpcnet

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/Iyad-Abdelkhalek/raftkv/gen/raftkv/v1"
	"github.com/Iyad-Abdelkhalek/raftkv/internal/kv"
	"github.com/Iyad-Abdelkhalek/raftkv/internal/metrics"
	"github.com/Iyad-Abdelkhalek/raftkv/internal/raft"
)

// MaxMessageSize bounds a single gRPC message; InstallSnapshot carries the
// whole snapshot in one message.
const MaxMessageSize = 256 << 20

// DialOptions are used for every outgoing connection. Traffic is not
// encrypted; run the cluster on a private network or add TLS credentials.
func DialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(MaxMessageSize), grpc.MaxCallSendMsgSize(MaxMessageSize)),
		// gRPC's default reconnect backoff grows to 120s, so a peer that
		// restarts could stay unreachable long after it is back. Raft
		// retries every heartbeat anyway; keep reconnects close to that.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: time.Second,
		}),
	}
}

// NewClient opens a lazily connected client for a host:port address.
//
// It uses the passthrough resolver, so the host name is looked up again on
// every connection attempt. gRPC's default dns resolver caches the result and
// re-resolves at most every 30s, which would keep peers dialling a dead IP
// for that long after a Kubernetes pod is rescheduled with a new address.
func NewClient(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient("passthrough:///"+addr, DialOptions()...)
}

// ServerOptions should be passed to grpc.NewServer.
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{grpc.MaxRecvMsgSize(MaxMessageSize), grpc.MaxSendMsgSize(MaxMessageSize)}
}

// ---- Raft transport (client side) ----

// Transport implements raft.Transport over gRPC. Connections are created
// lazily and reused; gRPC reconnects them after failures.
type Transport struct {
	addrs map[uint64]string
	mu    sync.Mutex
	conns map[uint64]*grpc.ClientConn
}

// NewTransport returns a transport that reaches peer IDs at addrs.
func NewTransport(addrs map[uint64]string) *Transport {
	return &Transport{addrs: addrs, conns: map[uint64]*grpc.ClientConn{}}
}

func (t *Transport) client(id uint64) (pb.RaftClient, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c, ok := t.conns[id]; ok {
		return pb.NewRaftClient(c), nil
	}
	addr, ok := t.addrs[id]
	if !ok {
		return nil, fmt.Errorf("grpcnet: unknown peer %d", id)
	}
	c, err := NewClient(addr)
	if err != nil {
		return nil, err
	}
	t.conns[id] = c
	return pb.NewRaftClient(c), nil
}

// Close closes all connections.
func (t *Transport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	var errs []error
	for _, c := range t.conns {
		errs = append(errs, c.Close())
	}
	t.conns = map[uint64]*grpc.ClientConn{}
	return errors.Join(errs...)
}

func (t *Transport) RequestVote(ctx context.Context, to uint64, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	c, err := t.client(to)
	if err != nil {
		return nil, err
	}
	r, err := c.RequestVote(ctx, &pb.RequestVoteRequest{
		Term: a.Term, CandidateId: a.CandidateID, LastLogIndex: a.LastLogIndex, LastLogTerm: a.LastLogTerm, PreVote: a.PreVote,
	})
	if err != nil {
		return nil, err
	}
	return &raft.RequestVoteReply{Term: r.Term, VoteGranted: r.VoteGranted}, nil
}

func (t *Transport) AppendEntries(ctx context.Context, to uint64, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	c, err := t.client(to)
	if err != nil {
		return nil, err
	}
	entries := make([]*pb.Entry, len(a.Entries))
	for i, e := range a.Entries {
		entries[i] = &pb.Entry{Index: e.Index, Term: e.Term, Command: e.Command}
	}
	r, err := c.AppendEntries(ctx, &pb.AppendEntriesRequest{
		Term: a.Term, LeaderId: a.LeaderID, PrevLogIndex: a.PrevLogIndex, PrevLogTerm: a.PrevLogTerm,
		Entries: entries, LeaderCommit: a.LeaderCommit,
	})
	if err != nil {
		return nil, err
	}
	return &raft.AppendEntriesReply{
		Term: r.Term, Success: r.Success, ConflictTerm: r.ConflictTerm, ConflictIndex: r.ConflictIndex,
	}, nil
}

func (t *Transport) InstallSnapshot(ctx context.Context, to uint64, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	c, err := t.client(to)
	if err != nil {
		return nil, err
	}
	r, err := c.InstallSnapshot(ctx, &pb.InstallSnapshotRequest{
		Term: a.Term, LeaderId: a.LeaderID, LastIncludedIndex: a.LastIncludedIndex,
		LastIncludedTerm: a.LastIncludedTerm, Data: a.Data,
	})
	if err != nil {
		return nil, err
	}
	return &raft.InstallSnapshotReply{Term: r.Term}, nil
}

// ---- Raft service (server side) ----

// RaftService dispatches incoming Raft RPCs to a raft.Handler.
type RaftService struct {
	pb.UnimplementedRaftServer
	H raft.Handler
}

func (s *RaftService) RequestVote(_ context.Context, r *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	rep := s.H.HandleRequestVote(&raft.RequestVoteArgs{
		Term: r.Term, CandidateID: r.CandidateId, LastLogIndex: r.LastLogIndex, LastLogTerm: r.LastLogTerm, PreVote: r.PreVote,
	})
	return &pb.RequestVoteResponse{Term: rep.Term, VoteGranted: rep.VoteGranted}, nil
}

func (s *RaftService) AppendEntries(_ context.Context, r *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	entries := make([]raft.Entry, len(r.Entries))
	for i, e := range r.Entries {
		entries[i] = raft.Entry{Index: e.Index, Term: e.Term, Command: e.Command}
	}
	rep := s.H.HandleAppendEntries(&raft.AppendEntriesArgs{
		Term: r.Term, LeaderID: r.LeaderId, PrevLogIndex: r.PrevLogIndex, PrevLogTerm: r.PrevLogTerm,
		Entries: entries, LeaderCommit: r.LeaderCommit,
	})
	return &pb.AppendEntriesResponse{
		Term: rep.Term, Success: rep.Success, ConflictTerm: rep.ConflictTerm, ConflictIndex: rep.ConflictIndex,
	}, nil
}

func (s *RaftService) InstallSnapshot(_ context.Context, r *pb.InstallSnapshotRequest) (*pb.InstallSnapshotResponse, error) {
	rep := s.H.HandleInstallSnapshot(&raft.InstallSnapshotArgs{
		Term: r.Term, LeaderID: r.LeaderId, LastIncludedIndex: r.LastIncludedIndex,
		LastIncludedTerm: r.LastIncludedTerm, Data: r.Data,
	})
	return &pb.InstallSnapshotResponse{Term: rep.Term}, nil
}

// ---- KV service (server side) ----

// KVService exposes a kv.Server to clients.
type KVService struct {
	pb.UnimplementedKVServer
	S *kv.Server
	M *metrics.Metrics // optional
}

var opFromPB = map[pb.OpType]kv.OpType{
	pb.OpType_OP_TYPE_GET:    kv.OpGet,
	pb.OpType_OP_TYPE_PUT:    kv.OpPut,
	pb.OpType_OP_TYPE_APPEND: kv.OpAppend,
	pb.OpType_OP_TYPE_DELETE: kv.OpDelete,
}

var opToPB = map[kv.OpType]pb.OpType{
	kv.OpGet:    pb.OpType_OP_TYPE_GET,
	kv.OpPut:    pb.OpType_OP_TYPE_PUT,
	kv.OpAppend: pb.OpType_OP_TYPE_APPEND,
	kv.OpDelete: pb.OpType_OP_TYPE_DELETE,
}

// ErrBadRequest is returned for requests with an unknown op type.
var ErrBadRequest = errors.New("grpcnet: invalid op type")

func (s *KVService) Execute(ctx context.Context, r *pb.ExecuteRequest) (*pb.ExecuteResponse, error) {
	t, ok := opFromPB[r.Type]
	if !ok {
		return nil, ErrBadRequest
	}
	start := time.Now()
	res, err := s.S.Do(ctx, kv.Op{Type: t, Key: r.Key, Value: r.Value, ClientID: r.ClientId, Seq: r.Seq})
	var nl *kv.NotLeaderError
	var resp *pb.ExecuteResponse
	result := "ok"
	switch {
	case err == nil:
		resp = &pb.ExecuteResponse{Value: res.Value, Found: res.Found}
	case errors.As(err, &nl):
		resp, result = &pb.ExecuteResponse{Error: pb.ExecuteError_EXECUTE_ERROR_NOT_LEADER, LeaderId: nl.LeaderID}, "not_leader"
	case errors.Is(err, kv.ErrTimeout), errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		resp, result = &pb.ExecuteResponse{Error: pb.ExecuteError_EXECUTE_ERROR_TIMEOUT}, "timeout"
	default:
		result = "error"
	}
	if s.M != nil {
		s.M.Requests.WithLabelValues(t.String(), result).Inc()
		if result == "ok" {
			s.M.Latency.WithLabelValues(t.String()).Observe(time.Since(start).Seconds())
		}
	}
	if resp == nil {
		return nil, err
	}
	return resp, nil
}

func (s *KVService) Status(context.Context, *pb.StatusRequest) (*pb.StatusResponse, error) {
	st := s.S.Raft().Status()
	return &pb.StatusResponse{
		Id: st.ID, Role: st.Role.String(), Term: st.Term, LeaderId: st.LeaderID,
		CommitIndex: st.CommitIndex, LastApplied: st.LastApplied,
		LastLogIndex: st.LastLogIndex, SnapshotIndex: st.SnapshotIndex,
	}, nil
}

// ---- KV endpoint (client side) ----

// Endpoint is a kv.Endpoint backed by a remote node.
type Endpoint struct{ C pb.KVClient }

func (e *Endpoint) Do(ctx context.Context, op kv.Op) (kv.Result, error) {
	r, err := e.C.Execute(ctx, &pb.ExecuteRequest{
		Type: opToPB[op.Type], Key: op.Key, Value: op.Value, ClientId: op.ClientID, Seq: op.Seq,
	})
	if err != nil {
		return kv.Result{}, err
	}
	switch r.Error {
	case pb.ExecuteError_EXECUTE_ERROR_NOT_LEADER:
		return kv.Result{}, &kv.NotLeaderError{LeaderID: r.LeaderId}
	case pb.ExecuteError_EXECUTE_ERROR_TIMEOUT:
		return kv.Result{}, kv.ErrTimeout
	}
	return kv.Result{Value: r.Value, Found: r.Found}, nil
}

// Dial returns a kv.Client for a cluster whose nodes listen at addrs, and
// a function that closes its connections.
func Dial(addrs map[uint64]string) (*kv.Client, func() error, error) {
	eps := map[uint64]kv.Endpoint{}
	var conns []*grpc.ClientConn
	ids := make([]uint64, 0, len(addrs))
	for id, addr := range addrs {
		c, err := NewClient(addr)
		if err != nil {
			for _, c := range conns {
				c.Close()
			}
			return nil, nil, err
		}
		conns = append(conns, c)
		eps[id] = &Endpoint{C: pb.NewKVClient(c)}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	closeAll := func() error {
		var errs []error
		for _, c := range conns {
			errs = append(errs, c.Close())
		}
		return errors.Join(errs...)
	}
	return kv.NewClient(ids, func(id uint64) kv.Endpoint { return eps[id] }), closeAll, nil
}
