package mp3

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"MP3-Distributed-Key-Value-Store/config"
	"MP3-Distributed-Key-Value-Store/internal/ring"
	"MP3-Distributed-Key-Value-Store/internal/store"
	"MP3-Distributed-Key-Value-Store/internal/transport"
	"MP3-Distributed-Key-Value-Store/mp2/logging"
	"MP3-Distributed-Key-Value-Store/mp2/node"
)

type Runtime struct {
	Membership  *node.Node
	Coordinator *Coordinator
	Transport   *transport.GRPC
	Ring        *ring.Ring
	Disk        *store.Store
	Self        string
	machines    []config.Machine
}

// Start recovers disk state before exposing the KV service on MP2's gRPC port.
// machines.json is the initial fixed membership manifest on every VM; each VM
// must use the same port. Gossip tracks liveness without changing placement.
func Start(opts node.Options) (*Runtime, error) {
	// node.New also loads .env. Load it here so storage is recovered first.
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
		port, err = config.LoadEnvVar("MACHINE_PORT")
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
	replicationFactor, err := config.LoadEnvInt("REPLICATION_FACTOR")
	if err != nil {
		return nil, err
	}
	r, err := ring.New(addresses, replicationFactor)
	if err != nil {
		return nil, err
	}
	selfAddr := net.JoinHostPort(self.Host, port)
	dir := config.LoadEnvVarOr("KV_DATA_DIR", filepath.Join("data", "mp3", self.ID))
	timeout, err := config.LoadEnvDuration("KV_TIMEOUT", 5*time.Second)
	if err != nil {
		return nil, err
	}
	readQuorum, err := quorumFromEnv("READ_QUORUM", replicationFactor)
	if err != nil {
		return nil, err
	}
	writeQuorum, err := quorumFromEnv("WRITE_QUORUM", replicationFactor)
	if err != nil {
		return nil, err
	}
	if err := checkQuorumsOverlap(readQuorum, writeQuorum, replicationFactor); err != nil {
		return nil, err
	}
	disk, err := store.Open(dir, "strong-abd-v1\n"+selfAddr+"\n"+r.Digest()+"\n")
	if err != nil {
		return nil, fmt.Errorf("recover KV data: %w", err)
	}
	grpcTransport := &transport.GRPC{}
	opts.Port = port
	opts.FixedPeers = addresses
	n, err := node.New(opts)
	if err != nil {
		grpcTransport.Close()
		disk.Close()
		return nil, err
	}
	coordinator, err := New(Options{Self: selfAddr, Ring: r, Store: disk, Transport: grpcTransport, Timeout: timeout,
		Membership: n, ReadQuorum: readQuorum, WriteQuorum: writeQuorum, Log: logging.LogKeyOperation})
	if err != nil {
		n.Close()
		grpcTransport.Close()
		disk.Close()
		return nil, err
	}
	if err := coordinator.ResumeMode(); err != nil {
		n.Close()
		grpcTransport.Close()
		disk.Close()
		return nil, err
	}
	// The switch waits for operations in flight, so it must not hold up gossip.
	n.OnModeChange(func(node.Mode, node.Mode) {
		go func() {
			if err := coordinator.SwitchMode(); err != nil {
				logging.LogSystem(logging.Error, "mode switch: %v", err)
			}
		}()
	})
	coordinator.Register(n.GRPCServer())
	if err := n.Run(); err != nil {
		grpcTransport.Close()
		disk.Close()
		return nil, err
	}
	logging.LogSystem(logging.Info, "KV ready node=%s ringID=%s N=%d quorum=%d R=%d W=%d data=%s", selfAddr, ring.Hash(selfAddr), replicationFactor, r.Quorum(), readQuorum, writeQuorum, dir)
	return &Runtime{Membership: n, Coordinator: coordinator, Transport: grpcTransport, Ring: r, Disk: disk, Self: selfAddr, machines: machines}, nil
}

// checkQuorumsOverlap requires R + W > N, so every read quorum meets every write
// quorum in at least one replica.
func checkQuorumsOverlap(readQuorum, writeQuorum, replicationFactor int) error {
	if readQuorum+writeQuorum <= replicationFactor {
		return fmt.Errorf("READ_QUORUM %d + WRITE_QUORUM %d must be greater than REPLICATION_FACTOR %d", readQuorum, writeQuorum, replicationFactor)
	}
	return nil
}

// quorumFromEnv reads a quorum size from the named environment variable; it
// must be at least 1 and at most the replication factor.
func quorumFromEnv(name string, replicationFactor int) (int, error) {
	quorum, err := config.LoadEnvInt(name)
	if err != nil {
		return 0, err
	}
	if quorum < 1 || quorum > replicationFactor {
		return 0, fmt.Errorf("invalid %s %d: expected a number from 1 to %d", name, quorum, replicationFactor)
	}
	return quorum, nil
}
