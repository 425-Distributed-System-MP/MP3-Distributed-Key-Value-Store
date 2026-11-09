package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"MP3-Distributed-Key-Value-Store/api/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func testSettings(t *testing.T) settings {
	t.Helper()
	return settings{Address: "127.0.0.1:8080", Clients: 2, Duration: 60 * time.Millisecond, Timeout: time.Second,
		Keys: 8, Size: 1024, Prefix: "bench", Seed: 425, ClientID: "vm1", RunID: "test-trial", Output: filepath.Join(t.TempDir(), "result")}
}

func TestWorkloadMixRepeatabilityAndUniqueValues(t *testing.T) {
	cfg := testSettings(t)
	other := cfg
	other.RunID = "another-trial"
	a, b := newStream(cfg, 0), newStream(other, 0)
	seen := make(map[string]bool)
	var puts int
	for i := uint64(0); i < 2000; i++ {
		key, put, value := a.next(i, cfg.Keys)
		otherKey, otherPut, otherValue := b.next(i, cfg.Keys)
		if key < 0 || key >= cfg.Keys || key != otherKey || put != otherPut {
			t.Fatal("compared trials did not use identical in-range key/operation sequences")
		}
		if len(value) != 1024 || bytes.Equal(value, otherValue) {
			t.Fatal("PUT values must be 1 KiB and distinct across trials")
		}
		if put {
			puts++
			if seen[string(value)] {
				t.Fatal("PUT value repeated")
			}
			seen[string(value)] = true
		}
		if i%2 == 1 && puts != int(i+1)/2 {
			t.Fatal("each operation pair must contain one GET and one PUT")
		}
	}
	for _, variant := range []struct {
		cfg    settings
		worker int
	}{{cfg, 1}, {func() settings { s := cfg; s.ClientID = "vm2"; return s }(), 0}} {
		stream := newStream(variant.cfg, variant.worker)
		_, _, value := stream.next(0, cfg.Keys)
		baseline := newStream(cfg, 0)
		_, _, first := baseline.next(0, cfg.Keys)
		if bytes.Equal(value, first) {
			t.Fatal("different clients generated the same PUT value")
		}
	}
}

type testServer struct {
	pb.UnimplementedKVServer
	mu      sync.Mutex
	records map[string]*pb.Record
	fail    bool
	counter uint64
}

func (s *testServer) delay(ctx context.Context) error {
	timer := time.NewTimer(time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

func (s *testServer) Get(ctx context.Context, req *pb.OperationRequest) (*pb.OperationReply, error) {
	if err := s.delay(ctx); err != nil {
		return nil, err
	}
	if s.fail {
		return &pb.OperationReply{Record: &pb.Record{}}, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return &pb.OperationReply{Record: proto.Clone(s.records[req.Key]).(*pb.Record)}, nil
}

func (s *testServer) Put(ctx context.Context, req *pb.OperationRequest) (*pb.OperationReply, error) {
	if err := s.delay(ctx); err != nil {
		return nil, err
	}
	if s.fail {
		return nil, status.Error(codes.Unavailable, "test failure")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.counter++
	r := &pb.Record{Found: true, Value: bytes.Clone(req.Value), Version: &pb.Version{Counter: s.counter, Writer: "test"}}
	s.records[req.Key] = r
	return &pb.OperationReply{Record: proto.Clone(r).(*pb.Record)}, nil
}

func testClient(t *testing.T, cfg settings, fail bool) pb.KVClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	stub := &testServer{fail: fail, records: make(map[string]*pb.Record), counter: 1}
	for i := 0; i < cfg.Keys; i++ {
		stub.records[fmt.Sprintf("%s-%06d", cfg.Prefix, i)] = &pb.Record{Found: true, Value: make([]byte, cfg.Size), Version: &pb.Version{Counter: 1, Writer: "preload"}}
	}
	pb.RegisterKVServer(server, stub)
	go server.Serve(lis)
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///benchmark-test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	client := pb.NewKVClient(conn)
	// Establish transport outside the timed workload, as the real CLI does.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := client.Get(ctx, &pb.OperationRequest{Key: "bench-000000"}); err != nil {
		t.Fatal(err)
	}
	return client
}

func TestBenchmarkRecordsSequentialRequestsAndTotals(t *testing.T) {
	cfg := testSettings(t)
	result, err := benchmark(context.Background(), cfg, testClient(t, cfg, false))
	if err != nil || !result.Complete || result.Stats.Failed() != 0 {
		t.Fatalf("benchmark: %+v, %v", result, err)
	}
	var count, totalLatency int64
	for i := 0; i < cfg.Clients; i++ {
		file, err := os.Open(filepath.Join(cfg.Output, fmt.Sprintf("client-%03d.csv", i+1)))
		if err != nil {
			t.Fatal(err)
		}
		rows, err := csv.NewReader(file).ReadAll()
		file.Close()
		if err != nil || len(rows) < 3 {
			t.Fatalf("missing samples: %v", err)
		}
		var previousEnd int64
		for _, row := range rows[1:] {
			start, _ := strconv.ParseInt(row[3], 10, 64)
			latency, _ := strconv.ParseInt(row[4], 10, 64)
			if start < previousEnd || latency <= 0 || row[5] != "OK" {
				t.Fatalf("overlapping or unsuccessful requests: %v", row)
			}
			previousEnd = start + latency
			count++
			totalLatency += latency
		}
	}
	if count != result.Stats.Attempts || totalLatency != result.Stats.LatencyNS {
		t.Fatal("summary totals do not match raw samples")
	}
	for _, client := range result.Clients {
		if client.Elapsed < cfg.Duration.Seconds() || math.Abs(float64(client.Stats.Gets-client.Stats.Puts)) > 1 {
			t.Fatalf("client duration or mix: %+v", client)
		}
	}
	if result.Throughput != float64(result.Stats.Successful)/result.Elapsed || result.MeanLatencyMS != float64(totalLatency)/float64(count)/1e6 {
		t.Fatal("incorrect throughput or weighted mean latency")
	}
	data, err := os.ReadFile(filepath.Join(cfg.Output, "summary.json"))
	var saved summary
	if err != nil || json.Unmarshal(data, &saved) != nil || saved.Stats.Attempts != count {
		t.Fatal("summary JSON missing or inconsistent")
	}
}

func TestBenchmarkCountsMissingKeysAndRPCErrors(t *testing.T) {
	cfg := testSettings(t)
	result, err := benchmark(context.Background(), cfg, testClient(t, cfg, true))
	if err != nil || !result.Complete || result.Stats.Attempts == 0 || result.Throughput != 0 {
		t.Fatalf("unexpected result: %+v, %v", result, err)
	}
	if result.Stats.Errors["NOT_FOUND"] != result.Stats.Gets || result.Stats.Errors["Unavailable"] != result.Stats.Puts || result.Stats.Successful != 0 {
		t.Fatal("errors or NOT_FOUND were counted as successful operations")
	}
}

func TestCanceledBenchmarkPreservesPartialResults(t *testing.T) {
	cfg := testSettings(t)
	client := testClient(t, cfg, false)
	cfg.Duration = time.Second
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result, err := benchmark(ctx, cfg, client)
	if err != nil || result.Complete || result.Stats.Attempts != 0 {
		t.Fatalf("canceled run: %+v %v", result, err)
	}
	if _, err := os.Stat(filepath.Join(cfg.Output, "summary.json")); err != nil {
		t.Fatal("partial summary not saved")
	}
	if _, err := benchmark(context.Background(), cfg, client); err == nil {
		t.Fatal("existing result directory was overwritten")
	}
}

func TestMergeUsesSharedWindowAndWeightedMean(t *testing.T) {
	cfg := testSettings(t)
	cfg.Clients = 1
	cfg.StartAt = "2026-01-01T00:00:00Z"
	cfg.Duration = 10 * time.Second
	start, _ := time.Parse(time.RFC3339, cfg.StartAt)
	a := summarize(cfg, []clientResult{{ID: "vm1/1", Started: start, Finished: start.Add(10 * time.Second), Elapsed: 10, Complete: true,
		Stats: statistics{Attempts: 100, Successful: 90, Gets: 50, Puts: 50, LatencyNS: int64(time.Second), SuccessfulLatencyNS: int64(900 * time.Millisecond), Errors: map[string]int64{"Unavailable": 10}}}})
	b := summarize(cfg, []clientResult{{ID: "vm2/1", Started: start.Add(time.Second), Finished: start.Add(11 * time.Second), Elapsed: 10, Complete: true,
		Stats: statistics{Attempts: 300, Successful: 300, Gets: 150, Puts: 150, LatencyNS: int64(9 * time.Second), SuccessfulLatencyNS: int64(9 * time.Second)}}})
	merged, err := mergeSummaries([]summary{a, b})
	if err != nil || merged.Settings.Clients != 2 || merged.Elapsed != 11 || merged.Throughput != 390.0/11 || merged.MeanLatencyMS != 25 {
		t.Fatalf("aggregate: %+v %v", merged, err)
	}
	if _, err := mergeSummaries([]summary{a, a}); err == nil {
		t.Fatal("duplicate clients were accepted")
	}
	b.Settings.Seed++
	if _, err := mergeSummaries([]summary{a, b}); err == nil {
		t.Fatal("different workloads were merged")
	}
	a.Settings.StartAt = ""
	b.Settings = a.Settings
	if _, err := mergeSummaries([]summary{a, b}); err == nil || !strings.Contains(err.Error(), "start-at") {
		t.Fatal("unscheduled distributed trials were merged")
	}
}
