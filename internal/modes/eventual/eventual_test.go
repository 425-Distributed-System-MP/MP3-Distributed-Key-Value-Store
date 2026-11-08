package eventual

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"testing"
	"time"

	"MP3-Distributed-Key-Value-Store/api/pb"
	"MP3-Distributed-Key-Value-Store/internal/kvtest"
	"MP3-Distributed-Key-Value-Store/internal/replication"
	"MP3-Distributed-Key-Value-Store/internal/ring"
	"MP3-Distributed-Key-Value-Store/internal/store"
	"MP3-Distributed-Key-Value-Store/internal/transport"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const timeout = 300 * time.Millisecond

// newEventual returns the Eventual modes for the fixture's first replica, over
// all of the fixture's replicas. alive is nil when every replica counts as up.
func newEventual(t *testing.T, f *kvtest.Fixture, readQuorum, writeQuorum int, alive func(addr string) bool) *Eventual {
	t.Helper()
	addrs := f.Addrs()
	r, err := ring.New(addrs, 5)
	if err != nil {
		t.Fatalf("ring.New returned error: %v", err)
	}
	grpcTransport := &transport.GRPC{}
	group := &replication.Group{Ring: r, Transport: grpcTransport, Timeout: timeout, Alive: alive}
	t.Cleanup(func() {
		group.WaitForPropagation()
		grpcTransport.Close()
	})
	return New(group, addrs[0], readQuorum, writeQuorum)
}

func put(e *Eventual, key, value string) (replication.Result, error) {
	return e.Put(context.Background(), key, []byte(value))
}

// get without read repair.
func get(e *Eventual, key string) (replication.Result, error) {
	return e.Get(context.Background(), key, false)
}

// commonRecord returns the record every replica holds for key, and false if one
// has none or they differ.
func commonRecord(e *Eventual, addrs []string, key string) (store.Record, bool) {
	var common store.Record
	for i, addr := range addrs {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		reply, err := e.group.Transport.Query(ctx, addr, key, e.group.Ring.Digest())
		cancel()
		if err != nil || !reply.Record.Found || (i > 0 && reply.Record.Version != common.Version) {
			return store.Record{}, false
		}
		common = reply.Record
	}
	return common, true
}

func sorted(values []string) []string {
	values = slices.Clone(values)
	slices.Sort(values)
	return values
}

// held is the record replica addr holds for key.
func held(t *testing.T, e *Eventual, addr, key string) store.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	reply, err := e.group.Transport.Query(ctx, addr, key, e.group.Ring.Digest())
	if err != nil {
		t.Fatalf("expected %s to answer, got %v", addr, err)
	}
	return reply.Record
}

func TestEventualPutThenGet(t *testing.T) {
	e := newEventual(t, kvtest.New(t, 5), 3, 3, nil)

	result, err := put(e, "k", "v")
	if err != nil || len(result.Acknowledgers) != 3 {
		t.Fatalf("expected a put acknowledged by 3 replicas, got %+v, %v", result, err)
	}
	if result, err := get(e, "k"); err != nil || !result.Record.Found || string(result.Record.Value) != "v" {
		t.Fatalf("expected v, got %+v, %v", result, err)
	}
}

func TestEventualEmptyValueIsFoundNotNotFound(t *testing.T) {
	e := newEventual(t, kvtest.New(t, 5), 3, 3, nil)

	if _, err := put(e, "k", ""); err != nil {
		t.Fatalf("expected the put of an empty value to succeed, got %v", err)
	}
	result, err := get(e, "k")
	if err != nil || !result.Record.Found || result.Record.Value == nil || len(result.Record.Value) != 0 {
		t.Fatalf("expected a found key with empty bytes, got %+v, %v", result, err)
	}
}

func TestEventualGetOfAMissingKeyIsNotFound(t *testing.T) {
	e := newEventual(t, kvtest.New(t, 5), 3, 3, nil)
	if result, err := get(e, "missing"); err != nil || result.Record.Found {
		t.Fatalf("expected NOT_FOUND, got %+v, %v", result, err)
	}
}

func TestEventualLaterPutWins(t *testing.T) {
	// W is every replica, so all of them hold the first put before the second.
	e := newEventual(t, kvtest.New(t, 5), 1, 5, nil)

	put(e, "k", "first")
	put(e, "k", "second")
	if result, _ := get(e, "k"); string(result.Record.Value) != "second" {
		t.Fatalf("expected the later put to win, got %q", result.Record.Value)
	}
}

func TestEventualConcurrentPutsConvergeOnTheHighestVersion(t *testing.T) {
	f := kvtest.New(t, 5)
	e := newEventual(t, f, 3, 3, nil)

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			if _, err := put(e, "k", fmt.Sprintf("v%d", i)); err != nil {
				t.Errorf("expected put %d to succeed, got %v", i, err)
			}
		})
	}
	wg.Wait()

	// The puts that returned after W acks keep propagating in the background;
	// wait until every replica holds the same record, which is the winner.
	var winner store.Record
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("replicas did not converge on one record")
		}
		var converged bool
		if winner, converged = commonRecord(e, f.Addrs(), "k"); converged {
			break
		}
	}
	if result, _ := get(e, "k"); string(result.Record.Value) != string(winner.Value) {
		t.Fatalf("expected the get to return the winner %q, got %q", winner.Value, result.Record.Value)
	}
}

func TestEventualStillWorksWithThreeOfFiveDown(t *testing.T) {
	f := kvtest.New(t, 5)
	for _, i := range []int{2, 3, 4} {
		f.Down(i)
	}
	e := newEventual(t, f, 2, 2, nil)

	result, err := put(e, "k", "v")
	acked := slices.Clone(result.Acknowledgers)
	slices.Sort(acked)
	if want := f.Addrs()[:2]; err != nil || !slices.Equal(acked, sorted(want)) {
		t.Fatalf("expected a put acknowledged by the 2 replicas that are up, got %+v, %v", result, err)
	}
	if result, err := get(e, "k"); err != nil || string(result.Record.Value) != "v" {
		t.Fatalf("expected v, got %+v, %v", result, err)
	}
}

func TestEventualFourOfFiveDownTimesOut(t *testing.T) {
	f := kvtest.New(t, 5)
	for _, i := range []int{1, 2, 3, 4} {
		f.Down(i)
	}
	e := newEventual(t, f, 2, 2, nil)

	if _, err := put(e, "k", "v"); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("expected the put to time out, got %v", err)
	}
	if _, err := get(e, "k"); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("expected the get to time out, got %v", err)
	}
}

func TestEventualStaleReplicaVersionNeverWins(t *testing.T) {
	f := kvtest.New(t, 5)
	addrs := f.Addrs()

	// Replicas 0 and 1 hold an old version and are skipped by the put, which
	// is stored on the other three. Any 3 answers include an up-to-date one.
	stale := &pb.Record{Found: true, Value: []byte("old"), Version: &pb.Version{Counter: 1, Writer: "node-1"}}
	f.Stale(0, "k", stale)
	f.Stale(1, "k", stale)
	skipStale := func(addr string) bool { return addr != addrs[0] && addr != addrs[1] }
	if _, err := put(newEventual(t, f, 3, 3, skipStale), "k", "new"); err != nil {
		t.Fatalf("expected the put to succeed, got %v", err)
	}

	e := newEventual(t, f, 3, 3, nil)
	for range 20 {
		if result, _ := get(e, "k"); string(result.Record.Value) != "new" {
			t.Fatalf("expected a stale version never to win, got %q", result.Record.Value)
		}
	}
}

func TestEventualNotAppliedStillCountsAsAnAck(t *testing.T) {
	f := kvtest.New(t, 5)
	e := newEventual(t, f, 1, 3, nil)

	// Every replica already holds a newer version than the put will issue.
	newest := &pb.Record{Found: true, Value: []byte("newest"), Version: &pb.Version{Counter: math.MaxUint64, Writer: "node-9"}}
	for i := range 5 {
		f.Stale(i, "k", newest)
	}
	if result, err := put(e, "k", "v"); err != nil || len(result.Acknowledgers) != 3 {
		t.Fatalf("expected a put acknowledged by 3 replicas that did not apply it, got %+v, %v", result, err)
	}
	if result, _ := get(e, "k"); string(result.Record.Value) != "newest" {
		t.Fatalf("expected the newer version to stay, got %q", result.Record.Value)
	}
}

func TestEventualReplicasMarkedDownAreSkipped(t *testing.T) {
	f := kvtest.New(t, 5)
	addrs := f.Addrs()
	e := newEventual(t, f, 2, 2, func(addr string) bool { return slices.Contains(addrs[:2], addr) })

	result, err := put(e, "k", "v")
	acked := slices.Clone(result.Acknowledgers)
	slices.Sort(acked)
	if err != nil || !slices.Equal(acked, sorted(addrs[:2])) {
		t.Fatalf("expected only the up replicas to be used, got %+v, %v", result, err)
	}
}

func TestEventualFewerUpReplicasThanTheQuorumTimesOut(t *testing.T) {
	f := kvtest.New(t, 5)
	addrs := f.Addrs()
	e := newEventual(t, f, 3, 3, func(addr string) bool { return addr == addrs[0] })

	if _, err := put(e, "k", "v"); status.Code(err) != codes.Unavailable {
		t.Fatalf("expected the put to time out, got %v", err)
	}
}

func TestEventualVersionIsTheClockPlusTheNodeAddress(t *testing.T) {
	f := kvtest.New(t, 5)
	e := newEventual(t, f, 1, 1, nil)
	e.now = func() time.Time { return time.Unix(0, 1000) }

	if version := e.nextVersion(); version != (store.Version{Counter: 1000, Writer: f.Addrs()[0]}) {
		t.Fatalf("expected version 1000 from %s, got %v", f.Addrs()[0], version)
	}
}

func TestEventualVersionNeverRepeatsOrGoesBackwards(t *testing.T) {
	e := newEventual(t, kvtest.New(t, 5), 1, 1, nil)
	times := []int64{1000, 1000, 900, 2000}
	e.now = func() time.Time {
		now := time.Unix(0, times[0])
		times = times[1:]
		return now
	}

	for _, want := range []uint64{1000, 1001, 1002, 2000} {
		if counter := e.nextVersion().Counter; counter != want {
			t.Fatalf("expected version %d, got %d", want, counter)
		}
	}
}

func TestEventualRejectsAnEmptyKey(t *testing.T) {
	e := newEventual(t, kvtest.New(t, 5), 1, 1, nil)
	if _, err := put(e, "", "v"); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected an empty key to be invalid, got %v", err)
	}
}
