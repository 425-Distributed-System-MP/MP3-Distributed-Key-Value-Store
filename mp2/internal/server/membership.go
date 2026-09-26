package server

import (
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/425-Distributed-System-MP/MP2-Distributed-Group-Membership/api/pb"
)

type MembershipServer struct {
	pb.UnimplementedMembershipServiceServer

	mu           sync.Mutex
	selfID       *pb.NodeID
	isIntroducer bool
	members      map[string]*pb.MemberEntry

	// lastHeartbeatTime records, in local wall-clock time, the last time each
	// member's entry was seen to advance
	lastHeartbeatTime map[string]time.Time

	// failedAt records when a member was first marked FAILED
	failedAt map[string]time.Time

	// peerCursor is the index of the next peer to pick in round-robin peer selection
	peerCursor int
}

// NewMembershipServer creates a membership server seeded with just the local
// node, and records whether this machine is the introducer.
func NewMembershipServer(selfID *pb.NodeID, isIntroducer bool) *MembershipServer {
	s := &MembershipServer{
		selfID:            selfID,
		isIntroducer:      isIntroducer,
		members:           make(map[string]*pb.MemberEntry),
		lastHeartbeatTime: make(map[string]time.Time),
		failedAt:          make(map[string]time.Time),
	}

	s.members[nodeKey(selfID)] = &pb.MemberEntry{
		NodeId: selfID,
		Status: pb.MemberStatus_MEMBER_STATUS_ALIVE,
	}
	s.lastHeartbeatTime[nodeKey(selfID)] = time.Now()

	if isIntroducer {
		log.Printf("[introducer] this machine (%s) is the introducer; listening for join requests", nodeKey(selfID))
	}

	return s
}

// AddMembersFromIntroducer adds the membership list a newcomer received from
// the introducer's Join response into the local list.
func (s *MembershipServer) AddMembersFromIntroducer(entries []*pb.MemberEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	selfKey := nodeKey(s.selfID)
	for _, e := range entries {
		key := nodeKey(e.GetNodeId())
		if key == selfKey {
			continue
		}
		s.members[key] = e
		s.lastHeartbeatTime[key] = now
	}
}

// nodeKey identifies one run of a node. It includes the join timestamp so a
// node that leaves and restarts on the same address is a new member, rather
// than colliding with its old FAILED entry and its higher heartbeat counter.
func nodeKey(id *pb.NodeID) string {
	return fmt.Sprintf("%s:%d:%d", id.GetIp(), id.GetPort(), id.GetJoinedTimestamp())
}

// nodeAddr is the host:port a node can be dialed at.
func nodeAddr(id *pb.NodeID) string {
	return fmt.Sprintf("%s:%d", id.GetIp(), id.GetPort())
}

// Members returns a snapshot of the current membership list.
func (s *MembershipServer) Members() []*pb.MemberEntry {
	s.mu.Lock()
	defer s.mu.Unlock()

	entries := make([]*pb.MemberEntry, 0, len(s.members))
	for _, m := range s.members {
		entries = append(entries, m)
	}
	return entries
}

func (s *MembershipServer) AliveMembers() []*pb.MemberEntry {
	s.mu.Lock()
	defer s.mu.Unlock()

	entries := make([]*pb.MemberEntry, 0, len(s.members))
	for _, m := range s.members {
		if m.GetStatus() == pb.MemberStatus_MEMBER_STATUS_ALIVE {
			entries = append(entries, m)
		}
	}
	return entries
}
