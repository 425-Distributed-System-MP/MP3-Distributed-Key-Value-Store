package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"MP3-Distributed-Key-Value-Store/api/pb"
	"MP3-Distributed-Key-Value-Store/internal/ring"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type fakeCluster struct {
	mu      sync.Mutex
	ring    *ring.Ring
	records map[string]map[string]*pb.Record
	written map[string]*pb.Record
}

type fakeClient struct {
	pb.KVClient
	cluster *fakeCluster
	address string
	fault   string
}

func clone(record *pb.Record) *pb.Record {
	if record == nil {
		return &pb.Record{}
	}
	return proto.Clone(record).(*pb.Record)
}

func (f *fakeClient) Put(_ context.Context, request *pb.OperationRequest, _ ...grpc.CallOption) (*pb.OperationReply, error) {
	f.cluster.mu.Lock()
	defer f.cluster.mu.Unlock()
	record := &pb.Record{Found: true, Value: bytes.Clone(request.Value), Version: &pb.Version{Counter: 1, Writer: f.address}}
	f.cluster.written[request.Key] = clone(record)
	var acks []string
	// Model a successful quorum write whose other two replicas miss propagation.
	for _, replica := range f.cluster.ring.Replicas(request.Key)[:3] {
		f.cluster.records[replica.Addr][request.Key] = clone(record)
		acks = append(acks, replica.Addr)
	}
	return &pb.OperationReply{Record: clone(record), KeyId: ring.Hash(request.Key), Acknowledgers: acks}, nil
}

func (f *fakeClient) Query(ctx context.Context, request *pb.QueryRequest, _ ...grpc.CallOption) (*pb.ReplicaReply, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if f.fault == "offline" {
		return nil, status.Error(codes.Unavailable, "test replica offline")
	}
	f.cluster.mu.Lock()
	defer f.cluster.mu.Unlock()
	reply := &pb.ReplicaReply{NodeId: f.address, Record: clone(f.cluster.records[f.address][request.Key])}
	switch f.fault {
	case "wrong identity":
		reply.NodeId = "other-node:8080"
	case "newer write":
		reply.Record = &pb.Record{Found: true, Value: []byte("concurrent value"), Version: &pb.Version{Counter: 99, Writer: f.address}}
	case "conflicting value":
		reply.Record = clone(f.cluster.written[request.Key])
		reply.Record.Value = []byte("different bytes at the same tag")
	}
	return reply, nil
}

func (f *fakeClient) Update(_ context.Context, request *pb.UpdateRequest, _ ...grpc.CallOption) (*pb.ReplicaReply, error) {
	f.cluster.mu.Lock()
	defer f.cluster.mu.Unlock()
	f.cluster.records[f.address][request.Key] = clone(request.Record)
	return &pb.ReplicaReply{NodeId: f.address, Record: clone(request.Record)}, nil
}

func cluster(t *testing.T) (*fakeCluster, map[string]pb.KVClient, []string) {
	t.Helper()
	var addresses []string
	for i := 0; i < 5; i++ {
		addresses = append(addresses, fmt.Sprintf("node-%d:8080", i))
	}
	r, err := ring.New(addresses, 5)
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeCluster{ring: r, records: make(map[string]map[string]*pb.Record), written: make(map[string]*pb.Record)}
	clients := make(map[string]pb.KVClient)
	for _, address := range addresses {
		s.records[address] = make(map[string]*pb.Record)
		clients[address] = &fakeClient{cluster: s, address: address}
	}
	return s, clients, addresses
}

func TestRepeatableDistinctValues(t *testing.T) {
	seen := make(map[string]bool)
	for _, index := range []int{0, 1, 2, 9999, 99999} {
		value := valueFor(425, index, 1024)
		if len(value) != 1024 || !bytes.Equal(value, valueFor(425, index, 1024)) || seen[string(value)] {
			t.Fatalf("value is not distinct and repeatable at index %d", index)
		}
		if bytes.Equal(value, valueFor(426, index, 1024)) {
			t.Fatal("changing the seed did not change the value")
		}
		seen[string(value)] = true
	}
	if keyName("bench", 0) != "bench-000000" || keyName("bench", 99999) != "bench-099999" {
		t.Fatal("unexpected benchmark key range")
	}
}

func TestPreloadCompletesEveryReplica(t *testing.T) {
	s, clients, addresses := cluster(t)
	cfg := settings{Count: 12, Size: 1024, Prefix: "test", Seed: 425, Workers: 3,
		Timeout: time.Second, VerifyTimeout: time.Second}
	verified, err := preload(context.Background(), cfg, clients, s.ring, addresses, io.Discard)
	if err != nil || verified != int64(cfg.Count) {
		t.Fatalf("verified=%d: %v", verified, err)
	}
	for i := 0; i < cfg.Count; i++ {
		key := keyName(cfg.Prefix, i)
		for _, replica := range s.ring.Replicas(key) {
			stored := s.records[replica.Addr][key]
			if stored == nil || !stored.Found || !bytes.Equal(stored.Value, valueFor(cfg.Seed, i, cfg.Size)) {
				t.Fatalf("%q was not fully propagated to %s", key, replica.Addr)
			}
		}
	}
}

func TestPreloadRejectsIncompleteOrInconsistentReplicas(t *testing.T) {
	for _, test := range []struct{ fault, message string }{
		{"offline", "deadline exceeded"},
		{"wrong identity", "identity mismatch"},
		{"newer write", "concurrent write"},
		{"conflicting value", "different preload data"},
	} {
		t.Run(test.fault, func(t *testing.T) {
			s, clients, addresses := cluster(t)
			clients[addresses[4]].(*fakeClient).fault = test.fault
			cfg := settings{Count: 1, Size: 1024, Prefix: "test", Seed: 425, Workers: 1,
				Timeout: 20 * time.Millisecond, VerifyTimeout: 50 * time.Millisecond}
			started := time.Now()
			verified, err := preload(context.Background(), cfg, clients, s.ring, addresses, io.Discard)
			if verified != 0 || err == nil || !strings.Contains(err.Error(), test.message) {
				t.Fatalf("incorrectly accepted faulty replica: verified=%d error=%v", verified, err)
			}
			if time.Since(started) > time.Second {
				t.Fatal("replica verification exceeded its timeout")
			}
		})
	}
}
