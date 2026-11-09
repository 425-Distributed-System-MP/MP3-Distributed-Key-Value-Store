package kvtest

import (
	"context"
	"testing"
	"time"

	"MP3-Distributed-Key-Value-Store/api/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func dial(t *testing.T, addr string) pb.KVClient {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("failed to dial %s: %v", addr, err)
	}
	t.Cleanup(func() { conn.Close() })
	return pb.NewKVClient(conn)
}

func record(value string, counter uint64) *pb.Record {
	return &pb.Record{Found: true, Value: []byte(value), Version: &pb.Version{Counter: counter, Writer: "test"}}
}

func update(client pb.KVClient, key string, record *pb.Record) (*pb.ReplicaReply, error) {
	return client.Update(context.Background(), &pb.UpdateRequest{Key: key, Record: record})
}

func query(client pb.KVClient, key string) (*pb.ReplicaReply, error) {
	return client.Query(context.Background(), &pb.QueryRequest{Key: key})
}

func TestAddrsAreDistinct(t *testing.T) {
	addrs := New(t, 3).Addrs()
	distinct := make(map[string]bool)
	for _, addr := range addrs {
		distinct[addr] = true
	}
	if len(addrs) != 3 || len(distinct) != 3 {
		t.Fatalf("expected 3 distinct addresses, got %v", addrs)
	}
}

func TestUpdateThenQueryOnTheSameReplica(t *testing.T) {
	addr := New(t, 3).Addrs()[0]
	client := dial(t, addr)

	if _, err := update(client, "k", record("v", 1)); err != nil {
		t.Fatalf("Update returned error: %v", err)
	}
	reply, err := query(client, "k")
	if err != nil || !reply.GetRecord().GetFound() || string(reply.GetRecord().GetValue()) != "v" || reply.GetNodeId() != addr {
		t.Fatalf("expected to read v back from %s, got %v, %v", addr, reply, err)
	}
	if reply, _ := query(client, "missing"); reply.GetRecord().GetFound() {
		t.Fatal("expected a missing key not to be found")
	}
}

func TestDownReplicaTimesOutAndOthersStillAnswer(t *testing.T) {
	f := New(t, 3)
	f.Down(1)
	addrs := f.Addrs()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if _, err := dial(t, addrs[1]).Query(ctx, &pb.QueryRequest{Key: "k"}); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("expected the down replica to time out, got %v", err)
	}
	if _, err := query(dial(t, addrs[0]), "k"); err != nil {
		t.Fatalf("expected replica 0 to keep answering, got %v", err)
	}
}

func TestSlowReplicaAnswersAfterTheDelay(t *testing.T) {
	f := New(t, 2)
	f.Slow(1, 150*time.Millisecond)
	addrs := f.Addrs()

	start := time.Now()
	if _, err := query(dial(t, addrs[1]), "k"); err != nil {
		t.Fatalf("expected the slow replica to answer, got %v", err)
	}
	if time.Since(start) < 150*time.Millisecond {
		t.Fatal("expected the slow replica to hold the answer for the delay")
	}

	start = time.Now()
	if _, err := query(dial(t, addrs[0]), "k"); err != nil || time.Since(start) >= 150*time.Millisecond {
		t.Fatalf("expected replica 0 to answer without delay, got %v after %v", err, time.Since(start))
	}
}

func TestStaleLeavesAnOlderRecordThatOnlyANewerUpdateReplaces(t *testing.T) {
	f := New(t, 2)
	client := dial(t, f.Addrs()[0])

	f.Stale(0, "k", record("new", 5))
	f.Stale(0, "k", record("old", 2))
	reply, _ := query(client, "k")
	if string(reply.GetRecord().GetValue()) != "old" {
		t.Fatalf("expected Stale to leave the older record in place, got %q", reply.GetRecord().GetValue())
	}

	reply, _ = update(client, "k", record("older", 1))
	if string(reply.GetRecord().GetValue()) != "old" {
		t.Fatalf("expected an older update not to replace the record, got %q", reply.GetRecord().GetValue())
	}

	reply, _ = update(client, "k", record("newer", 3))
	if string(reply.GetRecord().GetValue()) != "newer" {
		t.Fatalf("expected a newer update to replace the stale record, got %q", reply.GetRecord().GetValue())
	}
}
