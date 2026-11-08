// Package replica answers other nodes' Query and Update.
package replica

import (
	"context"

	"MP3-Distributed-Key-Value-Store/internal/replication"
	"MP3-Distributed-Key-Value-Store/internal/ring"
	"MP3-Distributed-Key-Value-Store/internal/store"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Replica serves this node's copy of its keys.
type Replica struct {
	Self  string
	Ring  *ring.Ring
	Store *store.Store
	// Log traces requests received and answered; nil logs nothing.
	Log func(event, operation, key string)
}

func (r *Replica) check(key, digest string) error {
	if err := replication.CheckKey(key); err != nil {
		return err
	}
	if digest != r.Ring.Digest() {
		return status.Error(codes.FailedPrecondition, "ring configuration mismatch")
	}
	if !r.Ring.IsReplica(key, r.Self) {
		return status.Error(codes.FailedPrecondition, "node is not a replica for this key")
	}
	return nil
}

func (r *Replica) log(event, op, key string) {
	if r.Log != nil {
		r.Log(event, op, key)
	}
}

// Query returns the record held for key.
func (r *Replica) Query(ctx context.Context, key, digest string) (replication.Reply, error) {
	r.log("received", "get", key)
	defer r.log("responded", "get", key)
	if err := r.check(key, digest); err != nil {
		return replication.Reply{}, err
	}
	if err := ctx.Err(); err != nil {
		return replication.Reply{}, status.FromContextError(err).Err()
	}
	record, err := r.Store.Read(key)
	if err != nil {
		return replication.Reply{}, status.Errorf(codes.Internal, "read durable replica: %v", err)
	}
	return replication.Reply{Node: r.Self, Record: record}, nil
}

// Update stores record if it is newer, and returns what is held afterwards.
func (r *Replica) Update(ctx context.Context, key, digest string, record store.Record) (replication.Reply, error) {
	r.log("received", "put", key)
	defer r.log("responded", "put", key)
	if err := r.check(key, digest); err != nil {
		return replication.Reply{}, err
	}
	if err := ctx.Err(); err != nil {
		return replication.Reply{}, status.FromContextError(err).Err()
	}
	if err := record.Validate(); err != nil {
		return replication.Reply{}, status.Error(codes.InvalidArgument, err.Error())
	}
	current, err := r.Store.Update(key, record)
	if err != nil {
		return replication.Reply{}, status.Errorf(codes.Internal, "persist replica: %v", err)
	}
	return replication.Reply{Node: r.Self, Record: current}, nil
}
