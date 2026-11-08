package replication

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"MP3-Distributed-Key-Value-Store/internal/query"
	"MP3-Distributed-Key-Value-Store/internal/ring"
	"MP3-Distributed-Key-Value-Store/internal/store"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Group is how a node reaches a key's replicas.
type Group struct {
	Ring      *ring.Ring
	Transport Transport
	// Timeout bounds each call to a replica.
	Timeout time.Duration
	// Alive reports whether membership considers addr up; nil means all are.
	Alive func(addr string) bool

	workers sync.WaitGroup
}

// Addrs returns the key's replicas, only the up ones if onlyUp. Failures never
// change placement.
func (g *Group) Addrs(key string, onlyUp bool) []string {
	var addrs []string
	for _, replica := range g.Ring.Replicas(key) {
		if !onlyUp || g.Alive == nil || g.Alive(replica.Addr) {
			addrs = append(addrs, replica.Addr)
		}
	}
	return addrs
}

// Request is a query, or an update if write is set.
func (g *Group) Request(key string, write *store.Record) query.Operation[Reply] {
	return func(ctx context.Context, addr string) (Reply, error) {
		if write == nil {
			return g.Transport.Query(ctx, addr, key, g.Ring.Digest())
		}
		reply, err := g.Transport.Update(ctx, addr, key, g.Ring.Digest(), *write)
		if err == nil && reply.Record.Version.Compare(write.Version) < 0 {
			err = fmt.Errorf("replica acknowledged a lower tag")
		}
		return reply, err
	}
}

// Broadcast returns the first quorum valid replies from addrs. The late channel
// carries the remaining answers, failures included, and closes when all have
// answered or timed out.
func (g *Group) Broadcast(ctx context.Context, addrs []string, quorum int, request query.Operation[Reply]) ([]Reply, <-chan query.Response[Reply], error) {
	g.workers.Add(len(addrs))
	responses, late, err := query.Broadcast(ctx, addrs, quorum, g.Timeout, func(ctx context.Context, addr string) (Reply, error) {
		defer g.workers.Done()
		reply, err := request(ctx, addr)
		if err == nil && reply.Node != addr {
			err = fmt.Errorf("replica identity mismatch")
		}
		if err == nil {
			err = reply.Record.Validate()
		}
		return reply, err
	})
	switch {
	case err == nil:
	case errors.Is(err, query.ErrTimeout):
		return nil, late, status.Errorf(codes.DeadlineExceeded, "quorum phase: got %d/%d responses", len(responses), quorum)
	case errors.Is(err, query.ErrUnavailable):
		return nil, late, status.Errorf(codes.Unavailable, "quorum unavailable: got %d/%d responses", len(responses), quorum)
	default:
		return nil, late, status.Errorf(status.FromContextError(err).Code(), "quorum phase: got %d/%d responses: %v", len(responses), quorum, err)
	}

	replies := make([]Reply, len(responses))
	for i, response := range responses {
		replies[i] = response.Value
	}
	return replies, late, nil
}

// Background runs f in a goroutine that WaitForPropagation waits for.
func (g *Group) Background(f func()) {
	g.workers.Add(1)
	go func() {
		defer g.workers.Done()
		f()
	}()
}

// WaitForPropagation waits for already-started RPCs, including writes continuing
// after acknowledgment. Call only after clients have stopped issuing operations.
func (g *Group) WaitForPropagation() { g.workers.Wait() }
