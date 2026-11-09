package server

import (
	"slices"
	"sync"
	"time"

	"MP3-Distributed-Key-Value-Store/mp2/api/pb"
	"MP3-Distributed-Key-Value-Store/mp2/internal/client"
	"MP3-Distributed-Key-Value-Store/mp2/internal/membership"
	"MP3-Distributed-Key-Value-Store/mp2/logging"
)

type MembershipServer struct {
	pb.UnimplementedMembershipServiceServer

	mu           sync.RWMutex
	selfID       *pb.NodeID
	isIntroducer bool
	// introducerAddr is the host:port JoinGroup sends join requests to
	introducerAddr string
	members        map[membership.NodeKey]*pb.MemberEntry
	// Fixed MP3 groups retain failed members; only explicit leave removes them.
	fixedGroup bool

	// startedAt is when this node's current run started (launch or last
	// rejoin); suspect times are shown relative to it
	startedAt time.Time

	// lastHeartbeatTime records, in local wall-clock time, the last time each
	// member's entry was seen to advance
	lastHeartbeatTime map[membership.NodeKey]time.Time

	// failedAt records when a member was first marked FAILED/LEFT
	failedAt map[membership.NodeKey]time.Time

	// suspectedAt records when a member was marked SUSPECTED
	suspectedAt map[membership.NodeKey]time.Time

	// suspects lists every suspicion this node raised or adopted since it
	// last joined, kept across removals for display_suspects
	suspects []SuspectRecord

	// peerCursor is the index of the next peer to pick in round-robin peer selection
	peerCursor int

	// dropRate is the group-wide receiver drop rate (percent) and its version
	dropRate *pb.DropRate

	// protocol is the group-wide mode (Gossip or Gossip+S) and its version
	protocol *pb.Protocol

	// consistency is the group-wide consistency mode and its version, UNSPECIFIED
	// until a non-introducer learns it; onModeChange runs when the consistency level changes
	consistency  *pb.ConsistencyMode
	onModeChange func(old, new pb.ConsistencyLevel)
}

// SuspectRecord is one suspicion of Node, Since after this process launched.
type SuspectRecord struct {
	Node  membership.NodeKey
	Since time.Duration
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
		suspectedAt:       make(map[membership.NodeKey]time.Time),
		startedAt:         time.Now(),
		dropRate:          &pb.DropRate{},
		protocol:          defaultProtocol(),
		consistency:       initialConsistency(isIntroducer),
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
	s.suspectedAt = make(map[membership.NodeKey]time.Time)
	s.suspects = nil
	s.startedAt = time.Now()
	s.peerCursor = 0
	s.dropRate = &pb.DropRate{}
	s.protocol = defaultProtocol()
	s.consistency = initialConsistency(s.isIntroducer)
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
func (s *MembershipServer) AddInfoFromIntroducer(entries []*pb.MemberEntry, dropRate *pb.DropRate, protocol *pb.Protocol, consistency *pb.ConsistencyMode) {
	s.mu.Lock()
	now := time.Now()
	dropRateAdopted := s.mergeDropRateLocked(dropRate)
	currentDropRate := cloneDropRate(s.dropRate)
	protocolAdopted := s.mergeProtocolLocked(protocol)
	currentProtocol := cloneProtocol(s.protocol)
	prevConsistency, consistencyAdopted := s.mergeConsistencyLocked(consistency)
	for _, e := range entries {
		key := membership.ToNodeKey(e.GetNodeId())
		s.members[key] = membership.CloneMemberEntry(e)
		s.lastHeartbeatTime[key] = now
		switch e.GetStatus() {
		case pb.MemberStatus_MEMBER_STATUS_SUSPECTED:
			s.suspectedAt[key] = now
		case pb.MemberStatus_MEMBER_STATUS_FAILED, pb.MemberStatus_MEMBER_STATUS_LEFT:
			s.failedAt[key] = now
		}
	}
	s.mu.Unlock()

	if dropRateAdopted {
		logging.LogSystem(logging.DropRate, "adopted %.1f%% (version %d) from the introducer", currentDropRate.GetRate(), currentDropRate.GetVersion())
	}
	if protocolAdopted {
		logging.LogSystem(logging.Info, "protocol adopted %s (version %d) from the introducer", protocolName(currentProtocol), currentProtocol.GetVersion())
	}
	if consistencyAdopted {
		s.announceConsistency(prevConsistency, "the introducer")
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

// SuspectHistory returns every suspicion this node has raised or adopted, in
// the order they happened.
func (s *MembershipServer) SuspectHistory() []SuspectRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.suspects)
}

// markSuspectedLocked moves an active member to SUSPECTED and starts its
// suspicion timeout. The caller must hold s.mu.
func (s *MembershipServer) markSuspectedLocked(key membership.NodeKey, m *pb.MemberEntry, now time.Time) {
	m.Status = pb.MemberStatus_MEMBER_STATUS_SUSPECTED
	s.suspectedAt[key] = now
	s.suspects = append(s.suspects, SuspectRecord{Node: key, Since: now.Sub(s.startedAt)})
}

// markAliveLocked moves a member to ALIVE, clearing any suspicion
func (s *MembershipServer) markAliveLocked(key membership.NodeKey, m *pb.MemberEntry, now time.Time) {
	m.Status = pb.MemberStatus_MEMBER_STATUS_ALIVE
	s.lastHeartbeatTime[key] = now
	delete(s.suspectedAt, key)
}

// markFailedLocked confirms a member as FAILED, which is final, and starts its cleanup timeout
func (s *MembershipServer) markFailedLocked(key membership.NodeKey, m *pb.MemberEntry, now time.Time) {
	m.Status = pb.MemberStatus_MEMBER_STATUS_FAILED
	s.failedAt[key] = now
	delete(s.suspectedAt, key)
}

// markLeftLocked records that a member voluntarily left and starts its cleanup timeout
func (s *MembershipServer) markLeftLocked(key membership.NodeKey, m *pb.MemberEntry, now time.Time) {
	m.Status = pb.MemberStatus_MEMBER_STATUS_LEFT
	s.failedAt[key] = now
	delete(s.suspectedAt, key)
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
	s.AddInfoFromIntroducer(resp.GetMembers(), resp.GetDropRate(), resp.GetProtocol(), resp.GetConsistencyMode())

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
