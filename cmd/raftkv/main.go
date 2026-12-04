// Command raftkv runs one node of a replicated key-value store.
//
//	raftkv -id 1 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -data ./data/1 -http :9001
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	pb "github.com/Iyad-Abdelkhalek/raftkv/gen/raftkv/v1"
	"github.com/Iyad-Abdelkhalek/raftkv/internal/cluster"
	"github.com/Iyad-Abdelkhalek/raftkv/internal/kv"
	"github.com/Iyad-Abdelkhalek/raftkv/internal/metrics"
	"github.com/Iyad-Abdelkhalek/raftkv/internal/raft"
	"github.com/Iyad-Abdelkhalek/raftkv/internal/transport/grpcnet"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "raftkv:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		id           = flag.Uint64("id", envUint("RAFTKV_ID", 0), "this node's ID (env RAFTKV_ID)")
		peersFlag    = flag.String("peers", os.Getenv("RAFTKV_PEERS"), "cluster members as id=host:port,... (env RAFTKV_PEERS)")
		listen       = flag.String("listen", os.Getenv("RAFTKV_LISTEN"), "gRPC listen address (default: this node's peer address)")
		dataDir      = flag.String("data", envStr("RAFTKV_DATA", "./data"), "directory for persistent state (env RAFTKV_DATA)")
		httpAddr     = flag.String("http", envStr("RAFTKV_HTTP", ":9000"), "HTTP address for /metrics, /healthz, /status")
		maxRaftState = flag.Int("max-raft-state", 4<<20, "snapshot when persisted Raft state exceeds this many bytes (0 = never)")
		electionTO   = flag.Duration("election-timeout", 300*time.Millisecond, "minimum election timeout")
		heartbeat    = flag.Duration("heartbeat", 50*time.Millisecond, "leader heartbeat interval")
		logLevel     = flag.String("log-level", "info", "debug, info, warn or error")
	)
	flag.Parse()

	var level slog.Level
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		return fmt.Errorf("bad -log-level: %w", err)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	peers, err := cluster.ParsePeers(*peersFlag)
	if err != nil {
		return fmt.Errorf("bad -peers: %w", err)
	}
	if *id == 0 {
		// In a Kubernetes StatefulSet, pod raftkv-0 is node 1, raftkv-1 is
		// node 2, and so on.
		host, _ := os.Hostname()
		if *id, err = cluster.IDFromHostname(host); err != nil {
			return fmt.Errorf("no -id given and %w", err)
		}
	}
	if _, ok := peers[*id]; !ok {
		return fmt.Errorf("-id %d is not in -peers", *id)
	}
	if *listen == "" {
		*listen = peers[*id]
	}

	storage, err := raft.OpenFileStorage(*dataDir)
	if err != nil {
		return err
	}
	transport := grpcnet.NewTransport(peers)
	defer transport.Close()

	srv, err := kv.NewServer(kv.ServerConfig{
		Raft: raft.Config{
			ID:                *id,
			Peers:             cluster.IDs(peers),
			Transport:         transport,
			Storage:           storage,
			ElectionTimeout:   *electionTO,
			HeartbeatInterval: *heartbeat,
		},
		MaxRaftState: *maxRaftState,
		Logger:       logger,
	})
	if err != nil {
		return err
	}
	defer srv.Stop()
	m := metrics.New(srv.Raft())

	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	gs := grpc.NewServer(grpcnet.ServerOptions()...)
	pb.RegisterRaftServer(gs, &grpcnet.RaftService{H: srv.Raft()})
	pb.RegisterKVServer(gs, &grpcnet.KVService{S: srv, M: m})
	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		// Ready once this node knows a leader, i.e. it can serve or redirect.
		if srv.Raft().LeaderID() == raft.None {
			http.Error(w, "no known leader", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		st := srv.Raft().Status()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": st.ID, "role": st.Role.String(), "term": st.Term, "leader_id": st.LeaderID,
			"commit_index": st.CommitIndex, "last_applied": st.LastApplied,
			"last_log_index": st.LastLogIndex, "snapshot_index": st.SnapshotIndex,
		})
	})
	hsrv := &http.Server{Addr: *httpAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	errCh := make(chan error, 2)
	go func() { errCh <- gs.Serve(lis) }()
	go func() {
		if err := hsrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	logger.Info("node started", "id", *id, "grpc", *listen, "http", *httpAddr, "data", *dataDir, "peers", peers)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	select {
	case s := <-sig:
		logger.Info("shutting down", "signal", s.String())
	case err := <-errCh:
		return err
	}
	hs.Shutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = hsrv.Shutdown(ctx)
	stopped := make(chan struct{})
	go func() { gs.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-ctx.Done():
		gs.Stop()
	}
	return nil
}

func envStr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envUint(k string, def uint64) uint64 {
	var v uint64
	if _, err := fmt.Sscan(os.Getenv(k), &v); err == nil {
		return v
	}
	return def
}
