// Package strong is the Strong mode: a multi-writer ABD register where every
// phase waits for a majority.
package strong

import (
	"bytes"
	"context"
	"time"

	"MP3-Distributed-Key-Value-Store/internal/replication"
	"MP3-Distributed-Key-Value-Store/internal/store"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Strong struct {
	Group *replication.Group
	// Store is this node's, where writer versions are reserved.
	Store *store.Store
	Self  string
	// Timeout bounds a whole put or get.
	Timeout time.Duration
}

// Put obtains a majority's maximum tag, durably reserves a strictly larger
// writer tag, then propagates the value until a majority holds that tag or higher.
func (s *Strong) Put(ctx context.Context, key string, value []byte) (replication.Result, error) {
	if err := replication.CheckKey(key); err != nil {
		return replication.Result{}, err
	}
	if len(value) > store.MaxValueSize {
		return replication.Result{}, status.Error(codes.InvalidArgument, "value exceeds 1 MiB")
	}
	ctx, cancel := context.WithTimeout(ctx, s.Timeout)
	defer cancel()

	// Phase 1: read the current maximum version from a majority of replicas.
	responses, err := s.phase(ctx, key, nil)
	if err != nil {
		return replication.Result{}, err
	}
	latest := replication.Maximum(responses)
	if err := ctx.Err(); err != nil {
		return replication.Result{}, status.FromContextError(err).Err()
	}

	// Phase 2: reserve a strictly larger version and propagate the value to a majority.
	counter, err := s.Store.Reserve(key, latest.Version.Counter)
	if err != nil {
		return replication.Result{}, status.Errorf(codes.Internal, "reserve writer version: %v", err)
	}

	// Phase 3: propagate the value with the reserved version to a majority of replicas.
	valueRecord := store.Record{Found: true, Value: bytes.Clone(value), Version: store.Version{Counter: counter, Writer: s.Self}}
	acks, err := s.phase(ctx, key, &valueRecord)
	if err != nil {
		return replication.Result{}, err
	}
	return replication.NewResult(key, valueRecord, acks), nil
}

// Get must write back even NOT_FOUND before returning. Otherwise a read could
// expose a partially written value which a subsequent majority read misses.
func (s *Strong) Get(ctx context.Context, key string) (replication.Result, error) {
	if err := replication.CheckKey(key); err != nil {
		return replication.Result{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.Timeout)
	defer cancel()

	// Phase 1: read the current maximum version from a majority of replicas.
	responses, err := s.phase(ctx, key, nil)
	if err != nil {
		return replication.Result{}, err
	}

	// Phase 2: write back the maximum version to a majority of replicas.
	latest := replication.Maximum(responses)
	acks, err := s.phase(ctx, key, &latest)
	if err != nil {
		return replication.Result{}, err
	}
	return replication.NewResult(key, latest, acks), nil
}

// phase sends one request to each of the key's replicas and returns once a
// majority has answered. Updates continue after that, bounded by Timeout, to
// propagate to all reachable copies. A majority is sufficient for safety; these
// extra completions are best effort.
func (s *Strong) phase(ctx context.Context, key string, write *store.Record) ([]replication.Reply, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	replies, _, err := s.Group.Broadcast(ctx, s.Group.Addrs(key, false), s.Group.Ring.Quorum(), s.Group.Request(key, write))
	return replies, err
}
