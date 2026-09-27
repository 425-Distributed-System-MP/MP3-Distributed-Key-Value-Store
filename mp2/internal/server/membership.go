package server

import (
	"sync"
	"time"

	"MP2-Distributed-Group-Membership/mp2/api/pb"
	"MP2-Distributed-Group-Membership/mp2/internal/client"
	"MP2-Distributed-Group-Membership/mp2/internal/logging"
	"MP2-Distributed-Group-Membership/mp2/internal/membership"
)

type MembershipServer struct {
	pb.UnimplementedMembershipServiceServer

	mu           sync.RWMutex
	selfID       *pb.NodeID
	isIntroducer bool
	// introducerAddr is the host:port JoinGroup sends join requests to
	introducerAddr string
	members        map[membership.NodeKey]*pb.MemberEntry
	mode           membership.GossipMode

	// lastHeartbeatTime records, in local wall-clock time, the last time each
	// member's entry was seen to advance
	lastHeartbeatTime map[membership.NodeKey]time.Time

	// failedAt records when a member was first marked FAILED/LEFT
	failedAt map[membership.NodeKey]time.Time

	// peerCursor is the index of the next peer to pick in round-robin peer selection
	peerCursor int

	// dropRate is the group-wide receiver drop rate (percent) and its version
	dropRate *pb.DropRate
}

// NewMembershipServer creates a membership server and records whether this
// machine is the introducer and where to reach it. Only the introducer starts
// with itself in the list; other nodes get their entry from the introducer.
func NewMembershipServer(host string, port uint32, isIntroducer bool, introducerAddr string) *MembershipServer {
	selfID := membership.NewNodeId(host, port)
	s := &MembershipServer{
		selfID:            selfID,
		isIntroducer:      isIntroducer,
		introducerAddr:    introducerAddr,
		members:           make(map[membership.NodeKey]*pb.MemberEntry),
		lastHeartbeatTime: make(map[membership.NodeKey]time.Time),
		failedAt:          make(map[membership.NodeKey]time.Time),
		dropRate:          &pb.DropRate{},
	}

	s.seedSelfLocked()

	if isIntroducer {
		logging.LogSystem(logging.Info, "this machine (%s) is the introducer; listening for join requests", membership.ToNodeKey(selfID))
	}

	return s
}

// SelfID returns this node's current ID.
func (s *MembershipServer) SelfID() *pb.NodeID {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.selfID
}

// Refresh the group information and send a new join request
func (s *MembershipServer) ReJoin() {
	oldId := s.SelfID()
	s.mu.Lock()
	s.selfID = membership.NewNodeId(oldId.Ip, oldId.Port)
	s.members = make(map[membership.NodeKey]*pb.MemberEntry)
	s.lastHeartbeatTime = make(map[membership.NodeKey]time.Time)
	s.failedAt = make(map[membership.NodeKey]time.Time)
	s.peerCursor = 0
	s.dropRate = &pb.DropRate{}
	s.seedSelfLocked()
	s.mu.Unlock()

	s.JoinGroup()
}

// seedSelfLocked adds this node's own ALIVE entry and heartbeat time on the
// introducer, which acknowledges itself. Other nodes get both from the
// introducer's Join response. The caller must hold s.mu.
func (s *MembershipServer) seedSelfLocked() {
	if !s.isIntroducer {
		return
	}
	selfKey := membership.ToNodeKey(s.selfID)
	s.members[selfKey] = membership.NewMemberEntry(s.selfID)
	s.lastHeartbeatTime[selfKey] = time.Now()
}

// AddInfoFromIntroducer adds the membership list a newcomer received from
// the introducer's Join response into the local list, including the
// introducer's entry for this node.
func (s *MembershipServer) AddInfoFromIntroducer(entries []*pb.MemberEntry, dropRate *pb.DropRate) {
	s.mu.Lock()
	now := time.Now()
	adopted := s.mergeDropRateLocked(dropRate)
	current := cloneDropRate(s.dropRate)
	for _, e := range entries {
		key := membership.ToNodeKey(e.GetNodeId())
		s.members[key] = membership.CloneMemberEntry(e)
		s.lastHeartbeatTime[key] = now
	}
	s.mu.Unlock()

	if adopted {
		logging.LogSystem(logging.DropRate, "adopted %.1f%% (version %d) from the introducer", current.GetRate(), current.GetVersion())
	}
}

// Add stores a copy of entry, replacing any entry with the same key.
func (s *MembershipServer) Add(entry *pb.MemberEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.members[membership.ToNodeKey(entry.GetNodeId())] = membership.CloneMemberEntry(entry)
}

// Remove deletes the entry with the same key as entry.
func (s *MembershipServer) Remove(entry *pb.MemberEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.members, membership.ToNodeKey(entry.GetNodeId()))
}

// Members returns a snapshot (copies) of the current membership list.
func (s *MembershipServer) Members() []*pb.MemberEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entries := make([]*pb.MemberEntry, 0, len(s.members))
	for _, m := range s.members {
		entries = append(entries, membership.CloneMemberEntry(m))
	}
	return entries
}

// AliveMembers returns a snapshot (copies) of the active members: ALIVE or SUSPECTED.
func (s *MembershipServer) AliveMembers() []*pb.MemberEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entries := make([]*pb.MemberEntry, 0, len(s.members))
	for _, m := range s.members {
		if isActive(m) {
			entries = append(entries, membership.CloneMemberEntry(m))
		}
	}
	return entries
}

// MemberCount returns the number of active members.
func (s *MembershipServer) MemberCount() int {
	return len(s.AliveMembers())
}

func isActive(m *pb.MemberEntry) bool {
	status := m.GetStatus()
	return status == pb.MemberStatus_MEMBER_STATUS_ALIVE || status == pb.MemberStatus_MEMBER_STATUS_SUSPECTED
}

// JoinGroup asks the introducer to add this node and merges the membership
// list it sends back. The introducer itself has no one to join, so it returns
// immediately. On failure the node stays up, unjoined.
func (s *MembershipServer) JoinGroup() error {
	if s.isIntroducer {
		return nil
	}

	logging.LogSystem(logging.Info, "sending join request to introducer at %s", s.introducerAddr)
	resp, err := client.SendJoinRequest(s.introducerAddr, s.SelfID())
	if err != nil {
		logging.LogSystem(logging.Error, "failed to join via introducer: %v; staying up unjoined", err)
		return err
	}
	s.AddInfoFromIntroducer(resp.GetMembers(), resp.GetDropRate())

	// The introducer's own entry in its reply identifies who acknowledged us.
	var introducerID *pb.NodeID
	for _, e := range resp.GetMembers() {
		if membership.NodeAddr(e.GetNodeId()) == s.introducerAddr {
			introducerID = e.GetNodeId()
			break
		}
	}
	logging.InformedEvent(logging.Join, introducerID, s.SelfID()).Log()
	return nil
}
