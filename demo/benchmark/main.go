// Benchmark measures the running KV service; it does not preload or change modes.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"MP3-Distributed-Key-Value-Store/api/pb"
	"MP3-Distributed-Key-Value-Store/internal/store"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
)

type settings struct {
	Address        string        `json:"address"`
	Clients        int           `json:"clients"`
	Duration       time.Duration `json:"duration_ns"`
	Timeout        time.Duration `json:"rpc_timeout_ns"`
	Keys           int           `json:"keys"`
	Size           int           `json:"value_bytes"`
	Prefix         string        `json:"prefix"`
	Seed           uint64        `json:"seed"`
	ClientID       string        `json:"client_id"`
	RunID          string        `json:"run_id"`
	StartAt        string        `json:"scheduled_start_utc,omitempty"`
	Output         string        `json:"-"`
	Workload       string        `json:"workload,omitempty"`
	HotKeys        int           `json:"hot_keys,omitempty"`
	HotProbability float64       `json:"hot_probability,omitempty"`
}

func (s settings) workload() string {
	if s.Workload == "" {
		return "uniform"
	}
	return s.Workload
}

func (s settings) validate() error {
	if _, _, err := net.SplitHostPort(s.Address); err != nil {
		return fmt.Errorf("invalid coordinator address: %w", err)
	}
	if s.Clients < 1 || s.Keys < 1 || s.Duration <= 0 || s.Timeout <= 0 {
		return errors.New("clients, keys, duration, and timeout must be positive")
	}
	if s.Size < 32 || s.Size > store.MaxValueSize {
		return errors.New("value-size must be between 32 and 1048576 bytes")
	}
	if s.workload() != "uniform" && s.workload() != "hotspot" {
		return errors.New("workload must be uniform or hotspot")
	}
	if s.workload() == "hotspot" && (s.HotKeys < 1 || s.HotKeys >= s.Keys || math.IsNaN(s.HotProbability) || math.IsInf(s.HotProbability, 0) || s.HotProbability <= 0 || s.HotProbability >= 1) {
		return errors.New("hotspot requires 0 < hot-keys < keys and 0 < hot-probability < 1")
	}
	if s.Prefix == "" || strings.ContainsAny(s.Prefix, " \t\r\n") {
		return errors.New("prefix must be nonempty without whitespace")
	}
	if s.ClientID == "" || s.RunID == "" || s.Output == "" || strings.ContainsRune(s.ClientID+s.RunID, '\x00') {
		return errors.New("client-id, run-id, and output must be nonempty; IDs cannot contain NUL")
	}
	if s.StartAt != "" {
		if _, err := time.Parse(time.RFC3339Nano, s.StartAt); err != nil {
			return fmt.Errorf("start-at must be an RFC3339 timestamp: %w", err)
		}
	}
	return nil
}

func connect(ctx context.Context, address string, timeout time.Duration) (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return nil, err
	}
	conn.Connect()
	ready, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		state := conn.GetState()
		if state == connectivity.Ready {
			return conn, nil
		}
		if !conn.WaitForStateChange(ready, state) {
			conn.Close()
			return nil, fmt.Errorf("coordinator %s not ready: %w", address, ready.Err())
		}
	}
}

func waitForStart(ctx context.Context, scheduled string) error {
	if scheduled == "" {
		return ctx.Err()
	}
	start, err := time.Parse(time.RFC3339Nano, scheduled)
	if err != nil {
		return err
	}
	delay := time.Until(start)
	if delay <= 0 {
		return errors.New("scheduled start already passed; choose a later start-at")
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

func run(args []string) error {
	if len(args) > 0 && args[0] == "merge" {
		return mergeCommand(args[1:])
	}
	hostname, err := os.Hostname()
	if err != nil {
		return err
	}
	var cfg settings
	flags := flag.NewFlagSet("benchmark", flag.ContinueOnError)
	flags.StringVar(&cfg.Address, "addr", "127.0.0.1:8080", "coordinator host:port")
	flags.IntVar(&cfg.Clients, "clients", 1, "sequential clients to run concurrently on this machine")
	flags.DurationVar(&cfg.Duration, "duration", 3*time.Minute, "minimum workload duration per client; final RPC is allowed to finish")
	flags.DurationVar(&cfg.Timeout, "timeout", 10*time.Second, "timeout per RPC and for connection readiness")
	flags.IntVar(&cfg.Keys, "keys", 100000, "preloaded key count")
	flags.IntVar(&cfg.Size, "value-size", 1024, "bytes per value; must match the preloaded values")
	flags.StringVar(&cfg.Prefix, "prefix", "bench", "preloaded key prefix")
	flags.Uint64Var(&cfg.Seed, "seed", 425, "workload seed; reuse with the same client-id across compared variants")
	flags.StringVar(&cfg.ClientID, "client-id", hostname, "unique process label, e.g. vm1")
	flags.StringVar(&cfg.RunID, "run-id", time.Now().UTC().Format("20060102T150405.000000000Z"), "unique trial label; share across distributed clients")
	flags.StringVar(&cfg.StartAt, "start-at", "", "optional common future RFC3339 start time for distributed clients")
	flags.StringVar(&cfg.Output, "output", "", "new result directory; existing directories are never overwritten")
	flags.StringVar(&cfg.Workload, "workload", "uniform", "key distribution: uniform or hotspot")
	flags.IntVar(&cfg.HotKeys, "hot-keys", 10, "hotspot: first this many keys form the hot set")
	flags.Float64Var(&cfg.HotProbability, "hot-probability", 0.99, "hotspot: probability of choosing from the hot set, for both GET and PUT")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", flags.Args())
	}
	if cfg.Output == "" {
		cfg.Output = filepath.Join("demo", "test-results", "benchmark-"+time.Now().UTC().Format("20060102T150405.000000000Z"))
	}
	if err := cfg.validate(); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	conn, err := connect(ctx, cfg.Address, cfg.Timeout)
	if err != nil {
		return err
	}
	defer conn.Close()
	fmt.Printf("READY: clients=%d coordinator=%s duration=%s seed=%d start-at=%s\n", cfg.Clients, cfg.Address, cfg.Duration, cfg.Seed, cfg.StartAt)
	result, err := benchmark(ctx, cfg, pb.NewKVClient(conn))
	if err != nil {
		return err
	}
	fmt.Printf("Result: %s\nSuccessful throughput: %.3f ops/s; mean latency (all attempts): %.3f ms; failed: %d\n",
		filepath.Join(cfg.Output, "summary.json"), result.Throughput, result.MeanLatencyMS, result.Stats.Failed())
	if !result.Complete || result.Stats.Failed() != 0 {
		return errors.New("benchmark incomplete or unsuccessful operations occurred; see summary and CSV samples")
	}
	return nil
}

func main() {
	if err := run(os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
