package kvtest

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"MP3-Distributed-Key-Value-Store/api/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// Fixture is a group of replica servers running inside one test, each on its
// own loopback port with its own in-memory store.
type Fixture struct {
	replicas []*replica
}

type replica struct {
	addr  string
	store *memStore

	// down makes the replica stop answering; delay is how long it holds each
	// request before handling it
	down  atomic.Bool
	delay atomic.Int64
}

// New starts n replica servers on 127.0.0.1:0 and stops them when the test ends.
func New(t *testing.T, n int) *Fixture {
	t.Helper()

	f := &Fixture{}
	for i := range n {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("failed to listen for replica %d: %v", i, err)
		}

		r := &replica{addr: lis.Addr().String(), store: newMemStore()}
		server := grpc.NewServer(grpc.UnaryInterceptor(r.intercept))
		pb.RegisterKVServer(server, &replicaServer{addr: r.addr, store: r.store})

		// Serve returns once Stop runs in the cleanup below.
		go server.Serve(lis)
		t.Cleanup(server.Stop)

		f.replicas = append(f.replicas, r)
	}
	return f
}

// Addrs returns the address of every replica, in the order they started.
// Down does not remove an address: a real membership list takes a while to
// notice a failure.
func (f *Fixture) Addrs() []string {
	addrs := make([]string, 0, len(f.replicas))
	for _, r := range f.replicas {
		addrs = append(addrs, r.addr)
	}
	return addrs
}

// Down makes replica i stop answering: its calls hang until the caller's
// deadline.
func (f *Fixture) Down(i int) {
	f.replicas[i].down.Store(true)
}

// Slow makes replica i answer every request after delay.
func (f *Fixture) Slow(i int, delay time.Duration) {
	f.replicas[i].delay.Store(int64(delay))
}

// Stale writes record straight into replica i's store under key, even if the
// store holds a newer version.
func (f *Fixture) Stale(i int, key string, record *pb.Record) {
	f.replicas[i].store.set(key, record)
}

// intercept holds back requests while the replica is Down or Slow.
func (r *replica) intercept(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if r.down.Load() {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	if delay := time.Duration(r.delay.Load()); delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	return handler(ctx, req)
}
