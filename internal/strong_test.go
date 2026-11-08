package mp3

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"MP3-Distributed-Key-Value-Store/internal/replication"
	"MP3-Distributed-Key-Value-Store/internal/ring"
	"MP3-Distributed-Key-Value-Store/internal/store"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type memoryNetwork struct {
	mu     sync.RWMutex
	nodes  map[string]*Coordinator
	before func(context.Context, string, string, string, *store.Record) error
}
type memoryTransport struct {
	network *memoryNetwork
	source  string
}

func (t memoryTransport) deliver(ctx context.Context, addr, key string, write *store.Record) (*Coordinator, error) {
	t.network.mu.RLock()
	hook := t.network.before
	node := t.network.nodes[addr]
	t.network.mu.RUnlock()
	if hook != nil {
		if err := hook(ctx, t.source, addr, key, write); err != nil {
			return nil, err
		}
	}
	if node == nil {
		return nil, status.Error(codes.Unavailable, "unreachable")
	}
	return node, nil
}
func (t memoryTransport) Query(ctx context.Context, addr, key, digest string) (replication.Reply, error) {
	n, err := t.deliver(ctx, addr, key, nil)
	if err != nil {
		return replication.Reply{}, err
	}
	return n.Query(ctx, key, digest)
}
func (t memoryTransport) Update(ctx context.Context, addr, key, digest string, r store.Record) (replication.Reply, error) {
	n, err := t.deliver(ctx, addr, key, &r)
	if err != nil {
		return replication.Reply{}, err
	}
	return n.Update(ctx, key, digest, r)
}
func (n *memoryNetwork) setHook(hook func(context.Context, string, string, string, *store.Record) error) {
	n.mu.Lock()
	n.before = hook
	n.mu.Unlock()
}

func newCluster(t *testing.T) ([]*Coordinator, *memoryNetwork) {
	t.Helper()
	return newClusterSize(t, 5)
}

func newClusterSize(t *testing.T, count int) ([]*Coordinator, *memoryNetwork) {
	t.Helper()
	addresses := make([]string, count)
	for i := range addresses {
		addresses[i] = fmt.Sprintf("n%d:1", i)
	}
	r, err := ring.New(addresses, 5)
	if err != nil {
		t.Fatal(err)
	}
	network := &memoryNetwork{nodes: make(map[string]*Coordinator)}
	var nodes []*Coordinator
	for _, member := range r.Nodes() {
		disk, err := store.Open(t.TempDir(), member.Addr)
		if err != nil {
			t.Fatal(err)
		}
		c, err := New(Options{Self: member.Addr, Ring: r, Store: disk, Transport: memoryTransport{network: network, source: member.Addr}, Timeout: 400 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		network.nodes[member.Addr] = c
		nodes = append(nodes, c)
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.WaitForPropagation()
		}
		for _, n := range nodes {
			n.opts.Store.Close()
		}
	})
	return nodes, network
}

// restart replaces the node's coordinator with one over the data directory dir,
// reopened after the old store closed, as a process restart does.
func restart(t *testing.T, network *memoryNetwork, old *Coordinator, dir string) *Coordinator {
	t.Helper()
	old.opts.Store.Close()
	disk, err := store.Open(dir, old.opts.Self)
	if err != nil {
		t.Fatal(err)
	}
	c, err := New(Options{Self: old.opts.Self, Ring: old.opts.Ring, Store: disk, Transport: old.opts.Transport, Timeout: old.opts.Timeout})
	if err != nil {
		t.Fatal(err)
	}
	network.mu.Lock()
	network.nodes[old.opts.Self] = c
	network.mu.Unlock()
	t.Cleanup(func() {
		c.WaitForPropagation()
		c.opts.Store.Close()
	})
	return c
}

func TestNonReplicaCoordinatorAndFixedPlacementWithTenNodes(t *testing.T) {
	nodes, network := newClusterSize(t, 10)
	key := "fixed-placement"
	var coordinator *Coordinator
	for _, n := range nodes {
		if !n.opts.Ring.IsReplica(key, n.opts.Self) {
			coordinator = n
			break
		}
	}
	put, err := coordinator.Put(context.Background(), key, []byte("v"))
	if err != nil {
		t.Fatal(err)
	}
	coordinator.WaitForPropagation()
	if local, err := coordinator.opts.Store.Read(key); err != nil || local.Found {
		t.Fatalf("non-replica stored value: %+v %v", local, err)
	}
	if slices.Contains(coordinator.opts.Store.Keys(), key) {
		t.Fatal("writer metadata appeared in liststore")
	}
	for _, ack := range put.Acknowledgers {
		if !coordinator.opts.Ring.IsReplica(key, ack) {
			t.Fatal("acknowledgment from outside replica set")
		}
	}
	if get, err := coordinator.Get(context.Background(), key); err != nil || string(get.Record.Value) != "v" {
		t.Fatalf("non-replica get: %+v %v", get, err)
	}
	coordinator.WaitForPropagation()
	failed := make(map[string]bool)
	for _, n := range coordinator.opts.Ring.Replicas(key)[:3] {
		failed[n.Addr] = true
	}
	network.setHook(func(_ context.Context, _, target, _ string, _ *store.Record) error {
		if failed[target] {
			return status.Error(codes.Unavailable, "failed fixed replica")
		}
		return nil
	})
	// Seven machines remain reachable, but only two are replicas for this key.
	if _, err := coordinator.Get(context.Background(), key); err == nil {
		t.Fatal("failed replicas were replaced by other live nodes")
	}
}

func TestMisidentifiedReplicaCannotCountMultipleTimes(t *testing.T) {
	nodes, network := newCluster(t)
	// Several advertised endpoints reach the same process. Identity checking
	// must prevent counting this process as multiple distinct replicas.
	for i := 1; i < 4; i++ {
		network.nodes[nodes[i].opts.Self] = nodes[0]
	}
	if _, err := nodes[4].Get(context.Background(), "absent"); err == nil {
		t.Fatal("one replica counted multiple times")
	}
}

func TestStrongBinaryEmptyMissingAndLimit(t *testing.T) {
	nodes, _ := newCluster(t)
	for _, value := range [][]byte{{}, {0, 255, 0, 128}, bytes.Repeat([]byte{42}, store.MaxValueSize)} {
		put, err := nodes[0].Put(context.Background(), "k", value)
		if err != nil {
			t.Fatal(err)
		}
		get, err := nodes[4].Get(context.Background(), "k")
		if err != nil || !get.Record.Found || !bytes.Equal(get.Record.Value, value) || get.Record.Version != put.Record.Version {
			t.Fatalf("get mismatch: version=%s err=%v", get.Record.Version, err)
		}
		if len(put.Acknowledgers) != 3 {
			t.Fatal("put did not receive majority")
		}
	}
	missing, err := nodes[1].Get(context.Background(), "missing")
	if err != nil || missing.Record.Found {
		t.Fatalf("missing %+v %v", missing, err)
	}
	if _, err := nodes[0].Put(context.Background(), "k", make([]byte, store.MaxValueSize+1)); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversize: %v", err)
	}
}

func TestTwoFailuresAvailableThreeFailuresReturnError(t *testing.T) {
	nodes, network := newCluster(t)
	failed := map[string]bool{nodes[0].opts.Self: true, nodes[1].opts.Self: true}
	network.setHook(func(_ context.Context, _, target, _ string, _ *store.Record) error {
		if failed[target] {
			return status.Error(codes.Unavailable, "failed")
		}
		return nil
	})
	if _, err := nodes[4].Put(context.Background(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if r, err := nodes[3].Get(context.Background(), "k"); err != nil || string(r.Record.Value) != "v" {
		t.Fatalf("two failures: %+v %v", r, err)
	}
	for _, n := range nodes {
		n.WaitForPropagation()
	}
	failed[nodes[2].opts.Self] = true
	if _, err := nodes[4].Get(context.Background(), "missing"); err == nil {
		t.Fatal("minority returned NOT_FOUND success")
	}
	if _, err := nodes[4].Put(context.Background(), "k", []byte("minority")); err == nil {
		t.Fatal("minority put succeeded")
	}
}

func TestReadWritebackPreventsNewOldInversion(t *testing.T) {
	nodes, network := newCluster(t)
	// Model an interrupted put which reached just one replica.
	r := store.Record{Found: true, Value: []byte("partial"), Version: store.Version{Counter: 9, Writer: nodes[0].opts.Self}}
	if _, err := nodes[0].opts.Store.Update("k", r); err != nil {
		t.Fatal(err)
	}
	allowed := map[string]bool{nodes[0].opts.Self: true, nodes[1].opts.Self: true, nodes[2].opts.Self: true}
	network.setHook(func(_ context.Context, _, target, _ string, _ *store.Record) error {
		if !allowed[target] {
			return status.Error(codes.Unavailable, "partition")
		}
		return nil
	})
	get, err := nodes[1].Get(context.Background(), "k")
	if err != nil || string(get.Record.Value) != "partial" {
		t.Fatalf("first read: %+v %v", get, err)
	}
	for _, n := range nodes {
		n.WaitForPropagation()
	}
	// A different quorum contains only one member of the previous quorum.
	allowed = map[string]bool{nodes[2].opts.Self: true, nodes[3].opts.Self: true, nodes[4].opts.Self: true}
	get, err = nodes[4].Get(context.Background(), "k")
	if err != nil || string(get.Record.Value) != "partial" {
		t.Fatalf("new-old inversion: %+v %v", get, err)
	}
}

func TestGetRequiresSecondPhaseQuorumEvenForMissing(t *testing.T) {
	nodes, network := newCluster(t)
	network.setHook(func(ctx context.Context, _, target, _ string, write *store.Record) error {
		if write != nil && target != nodes[0].opts.Self && target != nodes[1].opts.Self {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})
	start := time.Now()
	if _, err := nodes[2].Get(context.Background(), "missing"); err == nil {
		t.Fatal("read returned without write-back quorum")
	}
	if time.Since(start) > time.Second {
		t.Fatal("read hung past timeout")
	}
}

func TestAcknowledgesHigherDurableTagsAndRejectsWrongRing(t *testing.T) {
	nodes, _ := newCluster(t)
	hi := store.Record{Found: true, Value: []byte("hi"), Version: store.Version{Counter: 8, Writer: nodes[0].opts.Self}}
	lo := store.Record{Found: true, Value: []byte("lo"), Version: store.Version{Counter: 7, Writer: nodes[0].opts.Self}}
	for _, n := range nodes {
		if _, err := n.opts.Store.Update("k", hi); err != nil {
			t.Fatal(err)
		}
	}
	group := nodes[0].group
	acks, _, err := group.Broadcast(context.Background(), group.Addrs("k", false), group.Ring.Quorum(), group.Request("k", &lo))
	if err != nil || len(acks) != 3 {
		t.Fatalf("higher tags did not qualify: %v", err)
	}
	if _, err := nodes[0].Query(context.Background(), "k", "other-ring"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("wrong ring: %v", err)
	}
}

func TestInterruptedWriterCannotReuseTagAfterRecovery(t *testing.T) {
	nodes, network := newCluster(t)
	writer := nodes[0]
	dir := t.TempDir()
	writer = restart(t, network, writer, dir)
	// The first write reserves a tag, reaches one replica, and times out.
	network.setHook(func(ctx context.Context, _, target, _ string, write *store.Record) error {
		if write != nil && target != nodes[1].opts.Self {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})
	if _, err := writer.Put(context.Background(), "k", []byte("interrupted")); err == nil {
		t.Fatal("minority write succeeded")
	}
	writer.WaitForPropagation()
	partial, err := nodes[1].opts.Store.Read("k")
	if err != nil || !partial.Found {
		t.Fatalf("partial write not delivered: %v", err)
	}
	writer = restart(t, network, writer, dir)
	// Hide that partial copy from the restarted writer's query quorum. Its
	// durable reservation, rather than a quorum observation, prevents tag reuse.
	network.setHook(func(_ context.Context, _, target, _ string, write *store.Record) error {
		if write == nil && target == nodes[1].opts.Self {
			return status.Error(codes.Unavailable, "hidden minority")
		}
		return nil
	})
	put, err := writer.Put(context.Background(), "k", []byte("after restart"))
	if err != nil || put.Record.Version.Compare(partial.Version) <= 0 {
		t.Fatalf("version reused after restart: %+v %v", put, err)
	}
	writer.WaitForPropagation()
	// An arbitrarily delayed packet from the interrupted write cannot roll back
	// a replica that has acknowledged the new tag.
	got, err := nodes[3].opts.Store.Update("k", partial)
	if err != nil || string(got.Value) != "after restart" {
		t.Fatalf("delayed packet rolled back state: %+v %v", got, err)
	}
}

func TestDistinctKeysProgressWhileOneKeyIsBlocked(t *testing.T) {
	nodes, network := newCluster(t)
	entered := make(chan struct{}, 1)
	network.setHook(func(ctx context.Context, _, _, key string, _ *store.Record) error {
		if key == "blocked" {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { nodes[0].Put(ctx, "blocked", []byte("a")); close(done) }()
	<-entered
	if _, err := nodes[0].Put(context.Background(), "free", []byte("b")); err != nil {
		t.Fatal(err)
	}
	cancel()
	<-done
}

type historyOp struct {
	start, end int64
	put        bool
	value      string
	found      bool
}

// This checker searches sequential register histories respecting real-time
// precedence. Its model contains only a value and existence bit, independent of ABD.
func linearizable(history []historyOp) bool {
	var visit func(uint64, string, bool) bool
	visit = func(placed uint64, value string, found bool) bool {
		if placed == (uint64(1)<<len(history))-1 {
			return true
		}
		for i, op := range history {
			if placed&(1<<i) != 0 {
				continue
			}
			eligible := true
			for j, prior := range history {
				if prior.end < op.start && placed&(1<<j) == 0 {
					eligible = false
					break
				}
			}
			if !eligible {
				continue
			}
			if op.put {
				if visit(placed|(1<<i), op.value, true) {
					return true
				}
			} else if op.found == found && (!found || op.value == value) {
				if visit(placed|(1<<i), value, found) {
					return true
				}
			}
		}
		return false
	}
	return visit(0, "", false)
}

func TestConcurrentHistoriesAreLinearizable(t *testing.T) {
	nodes, network := newCluster(t)
	var ticks atomic.Uint64
	network.setHook(func(ctx context.Context, _, _, _ string, _ *store.Record) error {
		delay := time.Duration(ticks.Add(1)%3) * time.Millisecond
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	for trial := 0; trial < 12; trial++ {
		key := fmt.Sprintf("history-%d", trial)
		var clock atomic.Int64
		var mu sync.Mutex
		var history []historyOp
		var versions []store.Version
		var wg sync.WaitGroup
		for client := 0; client < 3; client++ {
			wg.Go(func() {
				// Include concurrent requests from the same coordinating VM.
				coordinator := nodes[(trial+client)%2]
				value := fmt.Sprintf("client-%d", client)
				op := historyOp{start: clock.Add(1), put: true, value: value, found: true}
				result, err := coordinator.Put(context.Background(), key, []byte(value))
				op.end = clock.Add(1)
				if err != nil {
					t.Errorf("put: %v", err)
					return
				}
				mu.Lock()
				history = append(history, op)
				versions = append(versions, result.Record.Version)
				mu.Unlock()
				op = historyOp{start: clock.Add(1)}
				result, err = nodes[(client+2)%5].Get(context.Background(), key)
				op.end = clock.Add(1)
				if err != nil {
					t.Errorf("get: %v", err)
					return
				}
				op.value, op.found = string(result.Record.Value), result.Record.Found
				mu.Lock()
				history = append(history, op)
				mu.Unlock()
			})
		}
		wg.Wait()
		if len(history) != 6 || !linearizable(history) {
			t.Fatalf("not linearizable: %+v", history)
		}
		for i, v := range versions {
			if slices.Contains(versions[:i], v) {
				t.Fatalf("reused version %s", v)
			}
		}
	}
}

func TestHistoryCheckerRejectsStaleSequentialRead(t *testing.T) {
	if linearizable([]historyOp{{start: 1, end: 2, put: true, value: "new", found: true}, {start: 3, end: 4, value: "old", found: true}}) {
		t.Fatal("checker accepted stale read")
	}
}
