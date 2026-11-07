package mp3

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"time"

	"MP3-Distributed-Key-Value-Store/config"
	"MP3-Distributed-Key-Value-Store/internal/ring"
	"MP3-Distributed-Key-Value-Store/internal/store"
	"MP3-Distributed-Key-Value-Store/mp2/logging"
	"MP3-Distributed-Key-Value-Store/mp2/node"
)

type Runtime struct {
	Membership  *node.Node
	Coordinator *Coordinator
	Transport   *GRPCTransport
	Ring        *ring.Ring
	Disk        *store.Store
	Self        string
	machines    []config.Machine
}

// Start recovers disk state before exposing the KV service on MP2's gRPC port.
// machines.json is the initial fixed membership manifest on every VM; each VM
// must use the same port. Gossip tracks liveness without changing placement.
func Start(opts node.Options) (*Runtime, error) {
	// Node.Start also loads .env. Load it here so storage is recovered first.
	if err := config.LoadDotEnv(".env"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	machines, err := config.LoadMachines("config/machines.json")
	if err != nil {
		return nil, err
	}
	self, err := config.Self(machines)
	if err != nil {
		return nil, err
	}
	port := opts.Port
	if port == "" {
		port, err = config.LoadMachinePortFromEnv()
		if err != nil {
			return nil, err
		}
	}
	portNumber, err := strconv.ParseUint(port, 10, 16)
	if err != nil || portNumber == 0 {
		return nil, fmt.Errorf("invalid membership port %q", port)
	}
	addresses := make([]string, len(machines))
	for i, m := range machines {
		addresses[i] = net.JoinHostPort(m.Host, port)
	}
	r, err := ring.New(addresses)
	if err != nil {
		return nil, err
	}
	selfAddr := net.JoinHostPort(self.Host, port)
	dir := os.Getenv("KV_DATA_DIR")
	if dir == "" {
		dir = filepath.Join("data", "mp3", self.ID)
	}
	timeout := 5 * time.Second
	if text := os.Getenv("KV_TIMEOUT"); text != "" {
		timeout, err = time.ParseDuration(text)
		if err != nil || timeout <= 0 {
			return nil, fmt.Errorf("invalid KV_TIMEOUT %q", text)
		}
	}
	disk, err := store.Open(dir, "strong-abd-v1\n"+selfAddr+"\n"+r.Digest()+"\n")
	if err != nil {
		return nil, fmt.Errorf("recover KV data: %w", err)
	}
	transport := &GRPCTransport{}
	var membershipNode atomic.Pointer[node.Node]
	coordinator, err := New(Options{Self: selfAddr, Ring: r, Store: disk, Transport: transport, Timeout: timeout,
		Enabled: func() bool {
			n := membershipNode.Load()
			if n == nil {
				return false
			}
			mode, known := n.Mode()
			return known && mode == node.Strong
		}, Log: logging.LogKeyOperation})
	if err != nil {
		disk.Close()
		return nil, err
	}
	opts.Port = port
	opts.Register = coordinator.Register
	opts.FixedPeers = addresses
	n, err := node.Start(opts)
	if err != nil {
		transport.Close()
		disk.Close()
		return nil, err
	}
	membershipNode.Store(n)
	logging.LogSystem(logging.Info, "strong KV ready node=%s ringID=%s N=5 quorum=3 data=%s", selfAddr, ring.Hash(selfAddr), dir)
	return &Runtime{Membership: n, Coordinator: coordinator, Transport: transport, Ring: r, Disk: disk, Self: selfAddr, machines: machines}, nil
}
