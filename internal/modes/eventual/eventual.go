package eventual

import (
	"context"
	"sync"
	"time"

	"MP3-Distributed-Key-Value-Store/internal/replication"
	"MP3-Distributed-Key-Value-Store/internal/store"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Eventual struct {
	group       *replication.Group
	self        string
	readQuorum  int
	writeQuorum int

	// now is the clock the versions come from.
	now func() time.Time

	mu   sync.Mutex
	last uint64 // the last counter issued
}

func New(group *replication.Group, self string, readQuorum, writeQuorum int) *Eventual {
	return &Eventual{group: group, self: self, readQuorum: readQuorum, writeQuorum: writeQuorum, now: time.Now}
}

// Put sends a new version to the key's up replicas and returns once W have
// acknowledged. A replica holding a newer version keeps it and still counts. The
// rest keep receiving the write, bounded by Timeout.
func (e *Eventual) Put(ctx context.Context, key string, value []byte) (replication.Result, error) {
	if err := replication.CheckKey(key); err != nil {
		return replication.Result{}, err
	}
	if len(value) > store.MaxValueSize {
		return replication.Result{}, status.Error(codes.InvalidArgument, "value exceeds 1 MiB")
	}
	if err := ctx.Err(); err != nil {
		return replication.Result{}, status.FromContextError(err).Err()
	}

	record := store.Record{Found: true, Value: append([]byte{}, value...), Version: e.nextVersion()}
	replies, _, err := e.group.Broadcast(ctx, e.group.Addrs(key, true), e.writeQuorum, e.group.Request(key, &record))
	if err != nil {
		return replication.Result{}, err
	}
	return replication.NewResult(key, record, replies), nil
}

// Get returns the highest version among the first R answers from the key's up
// replicas; a replica without the key counts. With repair set (Eventual-RR) the
// later answers are collected and stale replicas repaired.
func (e *Eventual) Get(ctx context.Context, key string, repair bool) (replication.Result, error) {
	if err := replication.CheckKey(key); err != nil {
		return replication.Result{}, err
	}
	if err := ctx.Err(); err != nil {
		return replication.Result{}, status.FromContextError(err).Err()
	}

	addrs := e.group.Addrs(key, true)
	replies, late, err := e.group.Broadcast(ctx, addrs, e.readQuorum, e.group.Request(key, nil))
	if err != nil {
		return replication.Result{}, err
	}
	latest := replication.Maximum(replies)
	if repair {
		e.group.Background(func() { e.repair(key, latest.Version, addrs, replies, late) })
	}
	// An empty value is still a found key, so it is empty bytes, never nil.
	latest.Value = append([]byte{}, latest.Value...)
	return replication.NewResult(key, latest, replies), nil
}

// nextVersion is the clock in nanoseconds with this node's address; if the clock
// repeats or goes back, the counter is the last one plus one.
func (e *Eventual) nextVersion() store.Version {
	e.mu.Lock()
	defer e.mu.Unlock()
	counter := uint64(e.now().UnixNano())
	if counter <= e.last {
		counter = e.last + 1
	}
	e.last = counter
	return store.Version{Counter: counter, Writer: e.self}
}
