// Package mp3 is the key-value store. One Coordinator serves every consistency
// mode by following the group's mode.
package mp3

import (
	"context"
	"fmt"
	"sync"
	"time"

	"MP3-Distributed-Key-Value-Store/internal/modes/eventual"
	"MP3-Distributed-Key-Value-Store/internal/modes/strong"
	"MP3-Distributed-Key-Value-Store/internal/replica"
	"MP3-Distributed-Key-Value-Store/internal/replication"
	"MP3-Distributed-Key-Value-Store/internal/ring"
	"MP3-Distributed-Key-Value-Store/internal/store"
	"MP3-Distributed-Key-Value-Store/mp2/node"
)

// Membership is the group's consistency mode and version, and which members are
// alive. *node.Node implements it.
type Membership interface {
	Mode() (node.Mode, bool)
	ModeVersion() uint64
	RestoreMode(mode node.Mode, version uint64)
	Members() []node.Member
}

type Options struct {
	Self      string
	Ring      *ring.Ring
	Store     *store.Store
	Transport replication.Transport
	Timeout   time.Duration
	// Membership may be nil, meaning Strong with every replica up.
	Membership Membership
	// ReadQuorum and WriteQuorum are Eventual's R and W. Strong ignores them.
	ReadQuorum  int
	WriteQuorum int
	Log         func(event, operation, key string)
}

type Coordinator struct {
	opts Options

	group    *replication.Group
	strong   *strong.Strong
	eventual *eventual.Eventual
	replica  *replica.Replica

	// modeLock holds the mode steady while puts and gets run. Switching modes
	// requires a write lock.
	modeLock sync.RWMutex
	// appliedMode is the mode and version this node last applied to its store.
	appliedMode store.ModeRecord
}

func New(opts Options) (*Coordinator, error) {
	if opts.Ring == nil || opts.Store == nil || opts.Transport == nil || !opts.Ring.Contains(opts.Self) {
		return nil, fmt.Errorf("a coordinator needs a local identity, ring, disk store and transport")
	}
	if opts.ReadQuorum < 0 || opts.WriteQuorum < 0 || opts.ReadQuorum > opts.Ring.ReplicationFactor() || opts.WriteQuorum > opts.Ring.ReplicationFactor() {
		return nil, fmt.Errorf("read quorum %d and write quorum %d must both be between 1 and %d", opts.ReadQuorum, opts.WriteQuorum, opts.Ring.ReplicationFactor())
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 5 * time.Second
	}
	c := &Coordinator{opts: opts, appliedMode: store.ModeRecord{Mode: node.Strong.String()}}
	c.group = &replication.Group{Ring: opts.Ring, Transport: opts.Transport, Timeout: opts.Timeout, Alive: c.alive}
	c.strong = &strong.Strong{Group: c.group, Store: opts.Store, Self: opts.Self, Timeout: opts.Timeout}
	c.eventual = eventual.New(c.group, opts.Self, opts.ReadQuorum, opts.WriteQuorum)
	c.replica = &replica.Replica{Self: opts.Self, Ring: opts.Ring, Store: opts.Store, Log: opts.Log}
	return c, nil
}

// Put follows the group's consistency mode.
func (c *Coordinator) Put(ctx context.Context, key string, value []byte) (replication.Result, error) {
	c.modeLock.RLock()
	defer c.modeLock.RUnlock()
	if c.mode() == node.Strong {
		return c.strong.Put(ctx, key, value)
	}
	return c.eventual.Put(ctx, key, value)
}

// Get follows the group's consistency mode.
func (c *Coordinator) Get(ctx context.Context, key string) (replication.Result, error) {
	c.modeLock.RLock()
	defer c.modeLock.RUnlock()
	switch c.mode() {
	case node.Strong:
		return c.strong.Get(ctx, key)
	case node.EventualRR:
		return c.eventual.Get(ctx, key, true)
	}
	return c.eventual.Get(ctx, key, false)
}

// Query and Update answer other nodes' coordinators.
func (c *Coordinator) Query(ctx context.Context, key, digest string) (replication.Reply, error) {
	return c.replica.Query(ctx, key, digest)
}

func (c *Coordinator) Update(ctx context.Context, key, digest string, r store.Record) (replication.Reply, error) {
	return c.replica.Update(ctx, key, digest, r)
}

// WaitForPropagation waits for background writes and repairs. Call it only after
// clients have stopped.
func (c *Coordinator) WaitForPropagation() { c.group.WaitForPropagation() }

// mode is the group's consistency mode, Strong without membership.
func (c *Coordinator) mode() node.Mode {
	if c.opts.Membership == nil {
		return node.Strong
	}
	mode, _ := c.opts.Membership.Mode()
	return mode
}

// alive reports whether membership considers addr up.
func (c *Coordinator) alive(addr string) bool {
	if c.opts.Membership == nil {
		return true
	}
	for _, m := range c.opts.Membership.Members() {
		if m.Addr == addr {
			return m.Up
		}
	}
	return true
}
