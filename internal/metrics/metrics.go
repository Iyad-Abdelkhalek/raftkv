// Package metrics exposes Prometheus metrics for a raftkv node.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/Iyad-Abdelkhalek/raftkv/internal/raft"
)

// Metrics holds a node's request metrics and its registry.
type Metrics struct {
	Registry *prometheus.Registry
	Requests *prometheus.CounterVec   // labels: op, result
	Latency  *prometheus.HistogramVec // labels: op
}

// New registers Raft state gauges for node and request metrics.
func New(node *raft.Node) *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	gauge := func(name, help string, f func(raft.Status) float64) {
		reg.MustRegister(prometheus.NewGaugeFunc(
			prometheus.GaugeOpts{Namespace: "raftkv", Subsystem: "raft", Name: name, Help: help},
			func() float64 { return f(node.Status()) },
		))
	}
	gauge("term", "Current Raft term.", func(s raft.Status) float64 { return float64(s.Term) })
	gauge("is_leader", "1 if this node is the leader.", func(s raft.Status) float64 {
		if s.Role == raft.Leader {
			return 1
		}
		return 0
	})
	gauge("leader_id", "ID of the leader this node knows of (0 if none).", func(s raft.Status) float64 { return float64(s.LeaderID) })
	gauge("commit_index", "Highest log index known to be committed.", func(s raft.Status) float64 { return float64(s.CommitIndex) })
	gauge("last_applied", "Highest log index applied to the state machine.", func(s raft.Status) float64 { return float64(s.LastApplied) })
	gauge("last_log_index", "Index of the last entry in the log.", func(s raft.Status) float64 { return float64(s.LastLogIndex) })
	gauge("snapshot_index", "Last index covered by the latest snapshot.", func(s raft.Status) float64 { return float64(s.SnapshotIndex) })

	m := &Metrics{
		Registry: reg,
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "raftkv", Subsystem: "kv", Name: "requests_total",
			Help: "Client requests handled by this node, by operation and result.",
		}, []string{"op", "result"}),
		Latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "raftkv", Subsystem: "kv", Name: "request_duration_seconds",
			Help:    "Time from receiving a request to its result being applied.",
			Buckets: prometheus.ExponentialBuckets(0.0005, 2, 14), // 0.5ms .. ~4s
		}, []string{"op"}),
	}
	reg.MustRegister(m.Requests, m.Latency)
	return m
}
