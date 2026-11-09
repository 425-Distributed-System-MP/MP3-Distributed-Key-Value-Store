// Package mp3 implements a multi-writer ABD register over five fixed replicas.
// Both reads and writes use two majority phases; failures never reduce quorum size.
package mp3

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"MP3-Distributed-Key-Value-Store/internal/ring"
	"MP3-Distributed-Key-Value-Store/internal/store"
	"bytes"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const Quorum = ring.ReplicationFactor/2 + 1

type Reply struct {
	Node   string
	Record store.Record
}

// Transport permits deterministic delay/partition tests without changing ABD.
type Transport interface {
	Query(context.Context, string, string, string) (Reply, error)
	Update(context.Context, string, string, string, store.Record) (Reply, error)
}

type Result struct {
	Record        store.Record
	KeyID         string
	Acknowledgers []string
}

type Options struct {
	Self      string
	Ring      *ring.Ring
	Store     *store.Store
	Transport Transport
	Timeout   time.Duration
	// Enabled is checked on coordinator and replica requests. Nil means enabled.
	Enabled func() bool
	Log     func(event, operation, key string)
}

type Coordinator struct {
	opts    Options
	workers sync.WaitGroup
}

// WaitForPropagation waits for already-started RPCs, including writes continuing
// after acknowledgment. Call only after clients have stopped issuing operations.
// It is useful before measurements that require every preload copy to finish.
func (c *Coordinator) WaitForPropagation() { c.workers.Wait() }

func New(opts Options) (*Coordinator, error) {
	if opts.Ring == nil || opts.Store == nil || opts.Transport == nil || !opts.Ring.Contains(opts.Self) {
		return nil, fmt.Errorf("strong store needs a local identity, ring, disk store and transport")
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 5 * time.Second
	}
	return &Coordinator{opts: opts}, nil
}

func (c *Coordinator) check(key string) error {
	if c.opts.Enabled != nil && !c.opts.Enabled() {
		return status.Error(codes.FailedPrecondition, "strong store is not ready or membership mode is not strong")
	}
	if key == "" {
		return status.Error(codes.InvalidArgument, "key must not be empty")
	}
	return nil
}

// Put obtains a majority's maximum tag, durably reserves a strictly larger
// writer tag, then propagates the value until a majority holds that tag or higher.
func (c *Coordinator) Put(ctx context.Context, key string, value []byte) (Result, error) {
	if err := c.check(key); err != nil {
		return Result{}, err
	}
	if len(value) > store.MaxValueSize {
		return Result{}, status.Error(codes.InvalidArgument, "value exceeds 1 MiB")
	}
	ctx, cancel := context.WithTimeout(ctx, c.opts.Timeout)
	defer cancel()

	// Phase 1: read the current maximum version from a majority of replicas.
	responses, err := c.phase(ctx, key, nil)
	if err != nil {
		return Result{}, err
	}
	latest := maximum(responses)
	if err := ctx.Err(); err != nil {
		return Result{}, status.FromContextError(err).Err()
	}

	// Phase 2: reserve a strictly larger version and propagate the value to a majority.
	counter, err := c.opts.Store.Reserve(key, latest.Version.Counter)
	if err != nil {
		return Result{}, status.Errorf(codes.Internal, "reserve writer version: %v", err)
	}

	// Phase 3: propagate the value with the reserved version to a majority of replicas.
	valueRecord := store.Record{Found: true, Value: bytes.Clone(value), Version: store.Version{Counter: counter, Writer: c.opts.Self}}
	acks, err := c.phase(ctx, key, &valueRecord)
	if err != nil {
		return Result{}, err
	}
	return makeResult(key, valueRecord, acks), nil
}

// Get must write back even NOT_FOUND before returning. Otherwise a read could
// expose a partially written value which a subsequent majority read misses.
func (c *Coordinator) Get(ctx context.Context, key string) (Result, error) {
	if err := c.check(key); err != nil {
		return Result{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.opts.Timeout)
	defer cancel()

	// Phase 1: read the current maximum version from a majority of replicas.
	responses, err := c.phase(ctx, key, nil)
	if err != nil {
		return Result{}, err
	}

	// Phase 2: write back the maximum version to a majority of replicas.
	latest := maximum(responses)
	acks, err := c.phase(ctx, key, &latest)
	if err != nil {
		return Result{}, err
	}
	return makeResult(key, latest, acks), nil
}

func maximum(replies []Reply) store.Record {
	var latest store.Record
	for _, r := range replies {
		if r.Record.Version.Compare(latest.Version) > 0 {
			latest = r.Record
		}
	}
	return latest
}

func makeResult(key string, r store.Record, replies []Reply) Result {
	result := Result{Record: r.Clone(), KeyID: ring.Hash(key)}
	for _, reply := range replies {
		result.Acknowledgers = append(result.Acknowledgers, reply.Node)
	}
	return result
}

// phase sends one request per distinct fixed replica. Updates continue after
// client acknowledgment, bounded by Timeout, to propagate to all reachable copies.
// A majority is sufficient for safety; these extra completions are best effort.
type phaseResponse struct {
	target string
	reply  Reply
	err    error
}

func (c *Coordinator) fanout(ctx context.Context, key string, write *store.Record) <-chan phaseResponse {
	rpcCtx, cancel := context.WithTimeout(ctx, c.opts.Timeout)
	results := make(chan phaseResponse, ring.ReplicationFactor)
	c.workers.Add(1)
	go func() {
		defer c.workers.Done()
		defer cancel()
		var requests sync.WaitGroup
		for _, replica := range c.opts.Ring.Replicas(key) {
			requests.Go(func() {
				var reply Reply
				var err error
				if write == nil {
					reply, err = c.opts.Transport.Query(rpcCtx, replica.Addr, key, c.opts.Ring.Digest())
				} else {
					reply, err = c.opts.Transport.Update(rpcCtx, replica.Addr, key, c.opts.Ring.Digest(), *write)
				}
				results <- phaseResponse{target: replica.Addr, reply: reply, err: err}
			})
		}
		requests.Wait()
	}()
	return results
}

func (c *Coordinator) phase(ctx context.Context, key string, write *store.Record) ([]Reply, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	var results <-chan phaseResponse

	if write == nil {
		// This is a query phase.
		queryCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		results = c.fanout(queryCtx, key, nil)
	} else {
		// This is an update phase.
		results = c.fanout(context.WithoutCancel(ctx), key, write)
	}

	var accepted []Reply
	var failures []string
	for received := 0; received < ring.ReplicationFactor; received++ {
		select {
		case <-ctx.Done():
			return nil, status.Errorf(status.FromContextError(ctx.Err()).Code(), "quorum phase: got %d/%d responses: %v", len(accepted), Quorum, ctx.Err())
		case response := <-results:
			err := response.err
			if err == nil && response.reply.Node != response.target {
				err = fmt.Errorf("replica identity mismatch")
			}
			if err == nil {
				err = response.reply.Record.Validate()
			}
			if err == nil && write != nil && response.reply.Record.Version.Compare(write.Version) < 0 {
				err = fmt.Errorf("replica acknowledged a lower tag")
			}
			if err != nil {
				failures = append(failures, response.target+": "+err.Error())
				continue
			}
			accepted = append(accepted, response.reply)
			if len(accepted) == Quorum {
				return accepted, nil
			}
		}
	}
	return nil, status.Errorf(codes.Unavailable, "quorum unavailable: got %d/%d responses (%s)", len(accepted), Quorum, strings.Join(failures, "; "))
}

func (c *Coordinator) replicaCheck(key, digest string) error {
	if err := c.check(key); err != nil {
		return err
	}
	if digest != c.opts.Ring.Digest() {
		return status.Error(codes.FailedPrecondition, "ring configuration mismatch")
	}
	if !c.opts.Ring.IsReplica(key, c.opts.Self) {
		return status.Error(codes.FailedPrecondition, "node is not a replica for this key")
	}
	return nil
}

func (c *Coordinator) log(event, op, key string) {
	if c.opts.Log != nil {
		c.opts.Log(event, op, key)
	}
}

func (c *Coordinator) Query(ctx context.Context, key, digest string) (Reply, error) {
	c.log("received", "get", key)
	defer c.log("responded", "get", key)
	if err := c.replicaCheck(key, digest); err != nil {
		return Reply{}, err
	}
	if err := ctx.Err(); err != nil {
		return Reply{}, status.FromContextError(err).Err()
	}
	r, err := c.opts.Store.Read(key)
	if err != nil {
		return Reply{}, status.Errorf(codes.Internal, "read durable replica: %v", err)
	}
	return Reply{Node: c.opts.Self, Record: r}, nil
}

func (c *Coordinator) Update(ctx context.Context, key, digest string, r store.Record) (Reply, error) {
	c.log("received", "put", key)
	defer c.log("responded", "put", key)
	if err := c.replicaCheck(key, digest); err != nil {
		return Reply{}, err
	}
	if err := ctx.Err(); err != nil {
		return Reply{}, status.FromContextError(err).Err()
	}
	if err := r.Validate(); err != nil {
		return Reply{}, status.Error(codes.InvalidArgument, err.Error())
	}
	current, err := c.opts.Store.Update(key, r)
	if err != nil {
		return Reply{}, status.Errorf(codes.Internal, "persist replica: %v", err)
	}
	return Reply{Node: c.opts.Self, Record: current}, nil
}
