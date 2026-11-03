package membership

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"MP3-Distributed-Key-Value-Store/mp2/api/pb"

	"google.golang.org/protobuf/proto"
)

// NodeKey identifies a node as "<ip>:<port>". It is the same across restarts of
// the node; JoinedTimestamp says which run of the node an entry describes.
type NodeKey string

// ToNodeKey formats a node ID as its NodeKey; this is also the node ID format
// used in log lines.
func ToNodeKey(id *pb.NodeID) NodeKey {
	return NodeKey(fmt.Sprintf("%s:%d", id.GetIp(), id.GetPort()))
}

// FromNodeKey parses a NodeKey back into a node ID, or returns nil if it is malformed.
// Assumes the host does not contain ':'.
func FromNodeKey(key NodeKey) *pb.NodeID {
	ip, portStr, ok := strings.Cut(string(key), ":")
	if !ok {
		return nil
	}

	port, err := strconv.ParseUint(portStr, 10, 32)
	if err != nil {
		return nil
	}

	return &pb.NodeID{Ip: ip, Port: uint32(port)}
}

// Run says which run of its node an ID describes: a restarted node has the
// same key but a larger run.
func Run(id *pb.NodeID) uint64 {
	return id.GetJoinedTimestamp()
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
