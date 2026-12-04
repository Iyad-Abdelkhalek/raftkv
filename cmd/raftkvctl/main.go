// Command raftkvctl is a client for a raftkv cluster.
//
//	raftkvctl -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 put greeting hello
//	raftkvctl get greeting
//	raftkvctl status
//	raftkvctl bench -clients 32 -duration 10s
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"google.golang.org/grpc"

	pb "github.com/Iyad-Abdelkhalek/raftkv/gen/raftkv/v1"
	"github.com/Iyad-Abdelkhalek/raftkv/internal/cluster"
	"github.com/Iyad-Abdelkhalek/raftkv/internal/kv"
	"github.com/Iyad-Abdelkhalek/raftkv/internal/transport/grpcnet"
)

const usage = `usage: raftkvctl [-peers id=addr,...] [-timeout d] <command> [args]

commands:
  get <key>
  put <key> <value>
  append <key> <value>
  delete <key>
  status                 show each node's role, term and log position
  bench [flags]          measure throughput and latency (see bench -h)

The peer list can also be set with RAFTKV_PEERS.`

func main() {
	peersFlag := flag.String("peers", envOr("RAFTKV_PEERS", "1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003"), "cluster members as id=host:port,...")
	timeout := flag.Duration("timeout", 10*time.Second, "overall timeout for a command")
	flag.Usage = func() { fmt.Fprintln(os.Stderr, usage) }
	flag.Parse()
	if flag.NArg() == 0 {
		flag.Usage()
		os.Exit(2)
	}
	peers, err := cluster.ParsePeers(*peersFlag)
	if err != nil {
		fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	cmd, args := flag.Arg(0), flag.Args()[1:]
	switch cmd {
	case "status":
		fatal(status(ctx, peers))
		return
	case "bench":
		fatal(bench(peers, args))
		return
	}

	client, closeFn, err := grpcnet.Dial(peers)
	if err != nil {
		fatal(err)
	}
	defer closeFn()
	need := map[string]int{"get": 1, "put": 2, "append": 2, "delete": 1}
	n, ok := need[cmd]
	if !ok {
		flag.Usage()
		os.Exit(2)
	}
	if len(args) != n {
		fatal(fmt.Errorf("%s takes %d argument(s)", cmd, n))
	}
	switch cmd {
	case "get":
		v, found, err := client.Get(ctx, args[0])
		fatal(err)
		if !found {
			fmt.Fprintln(os.Stderr, "(not found)")
			os.Exit(1)
		}
		fmt.Println(v)
	case "put":
		fatal(client.Put(ctx, args[0], args[1]))
	case "append":
		fatal(client.Append(ctx, args[0], args[1]))
	case "delete":
		found, err := client.Delete(ctx, args[0])
		fatal(err)
		if !found {
			fmt.Fprintln(os.Stderr, "(not found)")
		}
	}
}

func status(ctx context.Context, peers map[uint64]string) error {
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tADDRESS\tROLE\tTERM\tLEADER\tCOMMIT\tAPPLIED\tLAST LOG\tSNAPSHOT")
	for _, id := range cluster.IDs(peers) {
		conn, err := grpc.NewClient(peers[id], grpcnet.DialOptions()...)
		if err != nil {
			return err
		}
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		s, err := pb.NewKVClient(conn).Status(cctx, &pb.StatusRequest{})
		cancel()
		conn.Close()
		if err != nil {
			fmt.Fprintf(tw, "%d\t%s\tunreachable\t\t\t\t\t\t\n", id, peers[id])
			continue
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%d\t%d\t%d\t%d\t%d\t%d\n", id, peers[id], s.Role, s.Term, s.LeaderId,
			s.CommitIndex, s.LastApplied, s.LastLogIndex, s.SnapshotIndex)
	}
	return tw.Flush()
}

func bench(peers map[uint64]string, args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	clients := fs.Int("clients", 16, "concurrent clients")
	duration := fs.Duration("duration", 10*time.Second, "how long to run")
	keys := fs.Int("keys", 1000, "number of distinct keys")
	valueSize := fs.Int("value-size", 64, "value size in bytes for writes")
	writes := fs.Float64("writes", 0.5, "fraction of operations that are writes")
	_ = fs.Parse(args)

	value := strings.Repeat("x", *valueSize)
	var (
		mu        sync.Mutex
		latencies []time.Duration
		errs      int
		wg        sync.WaitGroup
	)
	deadline := time.Now().Add(*duration)
	start := time.Now()
	for range *clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client, closeFn, err := grpcnet.Dial(peers)
			if err != nil {
				mu.Lock()
				errs++
				mu.Unlock()
				return
			}
			defer closeFn()
			var local []time.Duration
			localErrs := 0
			for time.Now().Before(deadline) {
				op := kv.Op{Type: kv.OpGet, Key: fmt.Sprintf("key-%d", rand.N(*keys))}
				if rand.Float64() < *writes {
					op.Type, op.Value = kv.OpPut, value
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				t0 := time.Now()
				_, err := client.Do(ctx, op)
				cancel()
				if err != nil {
					localErrs++
					continue
				}
				local = append(local, time.Since(t0))
			}
			mu.Lock()
			latencies = append(latencies, local...)
			errs += localErrs
			mu.Unlock()
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	if len(latencies) == 0 {
		return fmt.Errorf("no operations succeeded (%d errors)", errs)
	}
	slices.Sort(latencies)
	pct := func(p float64) time.Duration { return latencies[int(p*float64(len(latencies)-1))] }
	fmt.Printf("clients=%d duration=%v writes=%.0f%% value=%dB keys=%d\n", *clients, duration.Round(time.Second), *writes*100, *valueSize, *keys)
	fmt.Printf("ops=%d errors=%d throughput=%.0f ops/s\n", len(latencies), errs, float64(len(latencies))/elapsed.Seconds())
	fmt.Printf("latency p50=%v p90=%v p99=%v max=%v\n",
		pct(0.50).Round(10*time.Microsecond), pct(0.90).Round(10*time.Microsecond),
		pct(0.99).Round(10*time.Microsecond), latencies[len(latencies)-1].Round(10*time.Microsecond))
	return nil
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func fatal(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "raftkvctl:", err)
		os.Exit(1)
	}
}
