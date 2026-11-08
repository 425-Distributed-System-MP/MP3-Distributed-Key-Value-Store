package node

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"

	"MP3-Distributed-Key-Value-Store/config"
	"MP3-Distributed-Key-Value-Store/mp1/querier"
	"MP3-Distributed-Key-Value-Store/mp2/api/pb"
	"MP3-Distributed-Key-Value-Store/mp2/internal/membership"
	"MP3-Distributed-Key-Value-Store/mp2/internal/server"
	"MP3-Distributed-Key-Value-Store/mp2/logging"

	"google.golang.org/grpc"
)

// Options configures Start.
type Options struct {
	// Port overrides MACHINE_PORT from .env when non-empty.
	Port string

	// FixedPeers bootstraps MP3's immutable group via gossip. Recovery then
	// works while the introducer is down, and failed members are retained.
	FixedPeers []string
}

// Member is one entry of the group's membership list.
type Member struct {
	ID   string // identifies the member in logs and list_mem
	Host string
	Addr string // host:port of the member's gRPC server
	Up   bool   // ALIVE; SUSPECTED, FAILED and LEFT members are down
}

// Node is a running membership node.
type Node struct {
	srv   *server.MembershipServer
	grpc  *grpc.Server
	lis   net.Listener
	self  *config.Machine
	port  string
	joins bool
}

// New builds a node without serving it: the membership state and a gRPC server
// with the membership service. Register other services on GRPCServer, then Run.
func New(opts Options) (*Node, error) {
	if err := config.LoadDotEnv(".env"); err != nil {
		logging.LogSystem(logging.Error, "failed to load .env file: %v", err)
	}

	if logsFile, err := config.LoadEnvVar("LOGS_FILE"); err != nil {
		logging.LogSystem(logging.Error, "%v; logging to the terminal only", err)
	} else if err := logging.Setup(logsFile); err != nil {
		logging.LogSystem(logging.Error, "%v; logging to the terminal only", err)
	}

	machines, err := config.LoadMachines("config/machines.json")
	if err != nil {
		return nil, fmt.Errorf("failed to load machines config: %w", err)
	}

	self, err := config.Self(machines)
	if err != nil {
		return nil, fmt.Errorf("failed to find this machine: %w", err)
	}

	introducer, err := config.Introducer(machines)
	if err != nil {
		return nil, fmt.Errorf("failed to find the introducer: %w", err)
	}

	introducerPort, err := config.LoadEnvVar("INTRODUCER_PORT")
	if err != nil {
		return nil, fmt.Errorf("failed to load introducer port: %w", err)
	}

	selfPortStr := opts.Port
	if selfPortStr == "" {
		if selfPortStr, err = config.LoadEnvVar("MACHINE_PORT"); err != nil {
			return nil, fmt.Errorf("failed to load this machine's port: %w", err)
		}
	}

	selfPort, err := strconv.ParseUint(selfPortStr, 10, 32)
	if err != nil {
		return nil, fmt.Errorf("failed to parse this machine's port %q: %w", selfPortStr, err)
	}
	introducerAddr := net.JoinHostPort(introducer.Host, introducerPort)
	membershipServer := server.NewMembershipServer(self.Host, uint32(selfPort), self.IsIntroducer(), introducerAddr)
	if len(opts.FixedPeers) > 0 {
		if err := membershipServer.BootstrapFixedGroup(opts.FixedPeers); err != nil {
			return nil, fmt.Errorf("bootstrap fixed membership: %w", err)
		}
	}

	lis, err := net.Listen("tcp", ":"+selfPortStr)
	if err != nil {
		return nil, fmt.Errorf("failed to listen on port %s: %w", selfPortStr, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterMembershipServiceServer(grpcServer, membershipServer)

	return &Node{srv: membershipServer, grpc: grpcServer, lis: lis, self: self, port: selfPortStr, joins: len(opts.FixedPeers) == 0}, nil
}

// GRPCServer is the node's gRPC server.
func (n *Node) GRPCServer() *grpc.Server {
	return n.grpc
}

// Close releases the listener of a node that was built but never run.
func (n *Node) Close() error {
	return n.lis.Close()
}

// Run starts serving, MP1's querier, the join and the gossip and failure
// detection loops. A failed join is returned.
func (n *Node) Run() error {
	go func() {
		logging.LogSystem(logging.Info, "membership service for %s listening on %s:%s", n.self.ID, n.self.Host, n.port)
		if err := n.grpc.Serve(n.lis); err != nil {
			logging.Fatal("membership service stopped serving: %v", err)
		}
	}()

	// MP1's log query service, on its own fixed port.
	go querier.RunServer()

	if n.joins {
		if err := n.srv.JoinGroup(); err != nil {
			n.grpc.Stop()
			return fmt.Errorf("failed to join the group: %w", err)
		}
	}

	n.srv.StartBackgroundLoops(context.Background())
	return nil
}

// Self returns this node's own entry in the membership list.
func (n *Node) Self() Member {
	return toMember(n.srv.SelfID(), true)
}

// Members returns every member of the list, down ones included, sorted by ID.
func (n *Node) Members() []Member {
	entries := n.srv.Members()
	members := make([]Member, 0, len(entries))
	for _, e := range entries {
		members = append(members, toMember(e.GetNodeId(), e.GetStatus() == pb.MemberStatus_MEMBER_STATUS_ALIVE))
	}
	slices.SortFunc(members, func(a, b Member) int { return strings.Compare(a.ID, b.ID) })
	return members
}

func toMember(id *pb.NodeID, up bool) Member {
	return Member{
		ID:   string(membership.ToNodeKey(id)),
		Host: id.GetIp(),
		Addr: membership.NodeAddr(id),
		Up:   up,
	}
}
