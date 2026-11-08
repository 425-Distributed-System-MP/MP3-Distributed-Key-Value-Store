package mp3

import (
	"context"
	"sync"
	"testing"
	"time"

	"MP3-Distributed-Key-Value-Store/internal/kvtest"
	"MP3-Distributed-Key-Value-Store/internal/replication"
	"MP3-Distributed-Key-Value-Store/internal/ring"
	"MP3-Distributed-Key-Value-Store/internal/store"
	"MP3-Distributed-Key-Value-Store/internal/transport"
	"MP3-Distributed-Key-Value-Store/mp2/node"
)

func TestNewRejectsAQuorumOutsideTheReplicationFactor(t *testing.T) {
	f := kvtest.New(t, 5)
	r, _ := ring.New(f.Addrs(), 5)
	disk, err := store.Open(t.TempDir(), "eventual-test\n")
	if err != nil {
		t.Fatalf("store.Open returned error: %v", err)
	}
	defer disk.Close()
	for _, quorums := range [][2]int{{-1, 2}, {2, -1}, {6, 2}, {2, 6}} {
		_, err := New(Options{Self: f.Addrs()[0], Ring: r, Store: disk, Transport: &transport.GRPC{}, ReadQuorum: quorums[0], WriteQuorum: quorums[1]})
		if err == nil {
			t.Fatalf("expected an error for read quorum %d and write quorum %d", quorums[0], quorums[1])
		}
	}
}

func TestStrongIsTheDefaultMode(t *testing.T) {
	c := newTestCoordinator(t, kvtest.New(t, 5), 1, 1)
	c.opts.Membership = nil
	if c.mode() != node.Strong {
		t.Fatal("expected a coordinator without a mode to be Strong")
	}
}

const testTimeout = 300 * time.Millisecond

// fakeMembership is a Membership whose mode can be switched and whose members
// are all up.
type fakeMembership struct {
	addrs []string

	mu      sync.Mutex
	mode    node.Mode
	version uint64
}

func (m *fakeMembership) Mode() (node.Mode, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.mode, true
}

func (m *fakeMembership) ModeVersion() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.version
}

func (m *fakeMembership) RestoreMode(mode node.Mode, version uint64) { m.set(mode, version) }

func (m *fakeMembership) set(mode node.Mode, version uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.mode, m.version = mode, version
}

func (m *fakeMembership) Members() []node.Member {
	var members []node.Member
	for _, addr := range m.addrs {
		members = append(members, node.Member{ID: addr, Addr: addr, Up: true})
	}
	return members
}

// newTestCoordinator returns a Coordinator for the fixture's first replica, over
// all of its replicas, in the Eventual-noRR mode until the test switches it.
func newTestCoordinator(t *testing.T, f *kvtest.Fixture, readQuorum, writeQuorum int) *Coordinator {
	t.Helper()
	addrs := f.Addrs()
	r, err := ring.New(addrs, 5)
	if err != nil {
		t.Fatalf("ring.New returned error: %v", err)
	}
	disk, err := store.Open(t.TempDir(), "coordinator-test\n")
	if err != nil {
		t.Fatalf("store.Open returned error: %v", err)
	}
	grpcTransport := &transport.GRPC{}
	c, err := New(Options{Self: addrs[0], Ring: r, Store: disk, Transport: grpcTransport, Timeout: testTimeout,
		Membership: &fakeMembership{addrs: addrs, mode: node.EventualNoRR},
		ReadQuorum: readQuorum, WriteQuorum: writeQuorum})
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	t.Cleanup(func() {
		c.WaitForPropagation()
		grpcTransport.Close()
		disk.Close()
	})
	return c
}

func put(c *Coordinator, key, value string) (replication.Result, error) {
	return c.Put(context.Background(), key, []byte(value))
}

func get(c *Coordinator, key string) (replication.Result, error) {
	return c.Get(context.Background(), key)
}

// held is the record replica addr holds for key.
func held(t *testing.T, c *Coordinator, addr, key string) store.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	reply, err := c.opts.Transport.Query(ctx, addr, key, c.opts.Ring.Digest())
	if err != nil {
		t.Fatalf("expected %s to answer, got %v", addr, err)
	}
	return reply.Record
}
