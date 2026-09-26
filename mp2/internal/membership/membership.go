package membership

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"MP2-Distributed-Group-Membership/mp2/api/pb"

	"google.golang.org/protobuf/proto"
)

type GossipMode int

const (
	GossipDefault   GossipMode = iota
	GossipSuspicion GossipMode = iota
)

// NodeKey identifies one run of a node as "<ip>:<port>:<joined_timestamp>".
// It includes the join timestamp so a node that leaves and restarts on the
// same address is a new member, rather than colliding with its old entry.
type NodeKey string

// ToNodeKey formats a node ID as its NodeKey; this is also the node ID format
// used in log lines.
func ToNodeKey(id *pb.NodeID) NodeKey {
	return NodeKey(fmt.Sprintf("%s:%d:%d", id.GetIp(), id.GetPort(), id.GetJoinedTimestamp()))
}

// FromNodeKey parses a NodeKey back into a node ID, or returns nil if it is malformed.
// Assumes the components do not contain ':'.
func FromNodeKey(key NodeKey) *pb.NodeID {
	items := strings.SplitN(string(key), ":", 3)
	if len(items) != 3 {
		return nil
	}

	port, err := strconv.ParseUint(items[1], 10, 32)
	if err != nil {
		return nil
	}

	timestamp, err := strconv.ParseUint(items[2], 10, 64)
	if err != nil {
		return nil
	}

	return &pb.NodeID{
		Ip:              items[0],
		Port:            uint32(port),
		JoinedTimestamp: timestamp,
	}
}

// NodeAddr is the host:port a node can be dialed at.
func NodeAddr(id *pb.NodeID) string {
	return fmt.Sprintf("%s:%d", id.GetIp(), id.GetPort())
}

// NewNodeId builds the ID for a new run of this node, versioned by the
// current time in milliseconds.
func NewNodeId(host string, port uint32) *pb.NodeID {
	return &pb.NodeID{
		Ip:              host,
		Port:            port,
		JoinedTimestamp: uint64(time.Now().UnixMilli()),
	}
}

// NewMemberEntry builds a fresh ALIVE entry for the given node.
func NewMemberEntry(nodeId *pb.NodeID) *pb.MemberEntry {
	return &pb.MemberEntry{
		NodeId:           nodeId,
		Status:           pb.MemberStatus_MEMBER_STATUS_ALIVE,
		HeartbeatCounter: 0,
		Incarnation:      0,
	}
}

func CloneMemberEntry(entry *pb.MemberEntry) *pb.MemberEntry {
	if entry == nil {
		return nil
	}
	return proto.Clone(entry).(*pb.MemberEntry)
}
