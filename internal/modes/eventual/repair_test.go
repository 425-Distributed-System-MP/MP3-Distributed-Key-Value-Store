package eventual

import (
	"context"
	"math"
	"testing"

	"MP3-Distributed-Key-Value-Store/api/pb"
	"MP3-Distributed-Key-Value-Store/internal/kvtest"
	"MP3-Distributed-Key-Value-Store/internal/replication"
	"MP3-Distributed-Key-Value-Store/internal/store"
)

// staleFixture returns a fixture where a put reached replicas 2, 3 and 4 only,
// replica 0 then got an old version and replica 1 never saw the key.
func staleFixture(t *testing.T) (*kvtest.Fixture, store.Record) {
	t.Helper()
	f := kvtest.New(t, 5)
	addrs := f.Addrs()
	skip := func(addr string) bool { return addr != addrs[0] && addr != addrs[1] }
	if _, err := put(newEventual(t, f, 3, 3, skip), "k", "new"); err != nil {
		t.Fatalf("expected the put to succeed, got %v", err)
	}
	f.Stale(0, "k", &pb.Record{Found: true, Value: []byte("old"), Version: &pb.Version{Counter: 1, Writer: "node-1"}})

	return f, recordOn(t, newEventual(t, f, 1, 1, nil), addrs[2], "k")
}

func TestReadRepairBringsStaleReplicasUpToDateAfterOneGet(t *testing.T) {
	f, newest := staleFixture(t)
	e := newEventual(t, f, 1, 1, nil)

	if _, err := e.Get(context.Background(), "k", true); err != nil {
		t.Fatalf("expected the get to succeed, got %v", err)
	}
	e.group.WaitForPropagation()

	for _, addr := range f.Addrs()[:2] {
		if got := recordOn(t, e, addr, "k"); got.Version != newest.Version || string(got.Value) != "new" {
			t.Fatalf("expected %s to hold %v new after one get, got %v %q", addr, newest.Version, got.Version, got.Value)
		}
	}
}

func TestReadRepairDoesNotOverwriteANewerPut(t *testing.T) {
	f, newest := staleFixture(t)
	e := newEventual(t, f, 1, 1, nil)
	addr := f.Addrs()[0]

	// A put newer than the one the get read lands on the replica before the repair does.
	f.Stale(0, "k", &pb.Record{Found: true, Value: []byte("newer"), Version: &pb.Version{Counter: math.MaxUint64, Writer: "node-9"}})
	e.repairReplica(context.Background(), "k", newest, replication.Reply{Node: addr})

	if got := recordOn(t, e, addr, "k"); string(got.Value) != "newer" {
		t.Fatalf("expected the newer put to survive the repair, got %q", got.Value)
	}
}

func TestGetWithoutReadRepairRepairsNothing(t *testing.T) {
	f, _ := staleFixture(t)
	e := newEventual(t, f, 1, 1, nil)

	if _, err := get(e, "k"); err != nil {
		t.Fatalf("expected the get to succeed, got %v", err)
	}
	e.group.WaitForPropagation()

	addrs := f.Addrs()
	if got := recordOn(t, e, addrs[0], "k"); string(got.Value) != "old" {
		t.Fatalf("expected the stale replica to stay stale, got %q", got.Value)
	}
	if got := recordOn(t, e, addrs[1], "k"); got.Found {
		t.Fatalf("expected the replica without the key to stay without it, got %q", got.Value)
	}
}

func TestReadRepairSkipsAKeyNoReplicaHas(t *testing.T) {
	f := kvtest.New(t, 5)
	e := newEventual(t, f, 1, 1, nil)

	if result, err := e.Get(context.Background(), "missing", true); err != nil || result.Record.Found {
		t.Fatalf("expected NOT_FOUND, got %+v, %v", result, err)
	}
	e.group.WaitForPropagation()

	if got := recordOn(t, e, f.Addrs()[0], "missing"); got.Found {
		t.Fatalf("expected nothing to be written for a missing key, got %q", got.Value)
	}
}
