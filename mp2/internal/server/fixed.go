package server

import (
	"fmt"
	"net"
	"strconv"
	"time"

	"MP3-Distributed-Key-Value-Store/mp2/api/pb"
	"MP3-Distributed-Key-Value-Store/mp2/internal/membership"
)

// BootstrapFixedGroup starts MP3's predetermined membership without requiring
// an available introducer during recovery. Gossip replaces run-zero placeholders
// with each live process's actual incarnation. Call before serving requests.
func (s *MembershipServer) BootstrapFixedGroup(addresses []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, addr := range addresses {
		host, portText, err := net.SplitHostPort(addr)
		if err != nil {
			return err
		}
		port, err := strconv.ParseUint(portText, 10, 16)
		if err != nil || port == 0 {
			return fmt.Errorf("invalid fixed member address %q", addr)
		}
		id := &pb.NodeID{Ip: host, Port: uint32(port)}
		key := membership.ToNodeKey(id)
		s.members[key] = &pb.MemberEntry{NodeId: id, Status: pb.MemberStatus_MEMBER_STATUS_SUSPECTED}
		s.lastHeartbeatTime[key] = time.Now()
	}
	s.fixedGroup = true
	s.members[membership.ToNodeKey(s.selfID)] = membership.NewMemberEntry(s.selfID)
	s.lastHeartbeatTime[membership.ToNodeKey(s.selfID)] = time.Now()
	// Every node starts in Strong at version 0.
	s.consistency = initialConsistency(true)
	return nil
}
