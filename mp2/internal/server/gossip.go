package server

import (
	"context"
	"math/rand/v2"
	"time"

	"MP3-Distributed-Key-Value-Store/mp2/api/pb"
	"MP3-Distributed-Key-Value-Store/mp2/internal/client"
	"MP3-Distributed-Key-Value-Store/mp2/internal/membership"
	"MP3-Distributed-Key-Value-Store/mp2/logging"
)

const (
	gossipInterval = 300 * time.Millisecond
	gossipFanout   = 3
)

func (s *MembershipServer) StartBackgroundLoops(ctx context.Context) {
	go s.gossipLoop(ctx)
	go s.failureDetectionLoop(ctx)
}

func (s *MembershipServer) gossipLoop(ctx context.Context) {
	ticker := time.NewTicker(gossipInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.gossipRound()
		}
	}
}

// gossipRound increments our own heartbeat counter, picks the next round-robin
func (s *MembershipServer) gossipRound() {
	s.mu.Lock()
	selfKey := membership.ToNodeKey(s.selfID)
	self, ok := s.members[selfKey]

	// have left the group, do not gossip
	if ok && self.GetStatus() == pb.MemberStatus_MEMBER_STATUS_LEFT {
		s.mu.Unlock()
		return
	}
	if ok {
		self.HeartbeatCounter++
		s.lastHeartbeatTime[selfKey] = time.Now()
	}
	peers, msg := s.prepareGossipLocked()
	s.mu.Unlock()

	for _, peerAddr := range peers {
		go func(addr string) {
			if err := client.SendGossip(addr, msg); err != nil {
				logging.LogSystem(logging.Error, "failed to gossip to %s: %v", addr, err)
			}
		}(peerAddr)
	}
}

// prepareGossipLocked picks the addresses of the next round-robin active peers and
// snapshots the membership list (active entries plus retained FAILED/LEFT entries)
// into a gossip message. The caller must hold s.mu.
func (s *MembershipServer) prepareGossipLocked() ([]string, *pb.GossipMessage) {
	selfKey := membership.ToNodeKey(s.selfID)

	alive := make([]membership.NodeKey, 0, len(s.members))
	snapshot := make([]*pb.MemberEntry, 0, len(s.members))
	for key, m := range s.members {
		if isActive(m) || m.GetStatus() == pb.MemberStatus_MEMBER_STATUS_LEFT || m.GetStatus() == pb.MemberStatus_MEMBER_STATUS_FAILED {
			snapshot = append(snapshot, membership.CloneMemberEntry(m))
		}
		if isActive(m) && key != selfKey {
			alive = append(alive, key)
		}
	}
	addrs := make([]string, 0, gossipFanout)
	for _, key := range s.nextPeersRoundRobin(alive) {
		addrs = append(addrs, membership.NodeAddr(s.members[key].GetNodeId()))
	}
	return addrs, &pb.GossipMessage{SenderNodeId: s.selfID, MemberEntries: snapshot, DropRate: cloneDropRate(s.dropRate), Protocol: cloneProtocol(s.protocol), ConsistencyMode: cloneConsistencyMode(s.consistency)}
}

// Gossip handles an incoming push from a peer. The drop rate it carries is
// merged before the drop decision, so rate changes reach every node even at
// high drop rates; the membership entries are then dropped with that rate.
func (s *MembershipServer) Gossip(ctx context.Context, req *pb.GossipMessage) (*pb.EmptyMessage, error) {
	senderId := req.GetSenderNodeId()

	// only process messages from non failed nodes
	s.mu.RLock()
	senderEntry := s.members[membership.ToNodeKey(senderId)]
	if !s.fixedGroup && senderEntry != nil && !isActive(senderEntry) && membership.Run(senderEntry.GetNodeId()) >= membership.Run(senderId) {
		s.mu.RUnlock()
		return &pb.EmptyMessage{}, nil
	}
	s.mu.RUnlock()

	s.mu.Lock()
	dropRateAdopted := s.mergeDropRateLocked(req.GetDropRate())
	currentDropRate := cloneDropRate(s.dropRate)
	protocolAdopted := s.mergeProtocolLocked(req.GetProtocol())
	currentProtocol := cloneProtocol(s.protocol)
	prevConsistency, consistencyAdopted := s.mergeConsistencyLocked(req.GetConsistencyMode())
	s.mu.Unlock()

	if dropRateAdopted {
		logging.LogSystem(logging.DropRate, "adopted %.1f%% (version %d) from %s", currentDropRate.GetRate(), currentDropRate.GetVersion(), membership.ToNodeKey(senderId))
	}
	if protocolAdopted {
		logging.LogSystem(logging.Info, "protocol adopted %s (version %d) from %s", protocolName(currentProtocol), currentProtocol.GetVersion(), membership.ToNodeKey(senderId))
	}
	if consistencyAdopted {
		s.announceConsistency(prevConsistency, string(membership.ToNodeKey(senderId)))
	}

	if rand.Float32() < currentDropRate.GetRate()/100 {
		logging.DetectedEvent(logging.Msg_Drop, senderId).Log()
		return &pb.EmptyMessage{}, nil
	}
	s.Merge(senderId, req.GetMemberEntries())
	return &pb.EmptyMessage{}, nil
}

// Merge applies every entry gossiped by sender to the local list, then logs
// the resulting changes after releasing the lock.
func (s *MembershipServer) Merge(sender *pb.NodeID, entries []*pb.MemberEntry) {
	var events []logging.Logger

	s.mu.Lock()
	for _, incoming := range entries {
		events = s.updateLocked(sender, incoming, events)
	}
	s.mu.Unlock()

	for _, e := range events {
		e.Log()
	}
}

// Update applies a single entry gossiped by sender to the local list, then
// logs the resulting change after releasing the lock.
func (s *MembershipServer) Update(sender *pb.NodeID, incoming *pb.MemberEntry) {
	s.mu.Lock()
	events := s.updateLocked(sender, incoming, nil)
	s.mu.Unlock()

	for _, e := range events {
		e.Log()
	}
}

// updateLocked applies the merge rule to one incoming entry and appends a log
// event for any change to events, which it returns. The caller must hold s.mu
// and log the events after releasing it.
func (s *MembershipServer) updateLocked(sender *pb.NodeID, incoming *pb.MemberEntry, events []logging.Logger) []logging.Logger {
	selfKey := membership.ToNodeKey(s.selfID)
	key := membership.ToNodeKey(incoming.GetNodeId())
	if key == selfKey {
		return s.refuteLocked(sender, incoming, events)
	}

	existing, known := s.members[key]
	existingStatus, incomingStatus := existing.GetStatus(), incoming.GetStatus()
	if !known {
		if incomingStatus != pb.MemberStatus_MEMBER_STATUS_ALIVE {
			return events
		}
		s.members[key] = membership.CloneMemberEntry(incoming)
		s.lastHeartbeatTime[key] = time.Now()
		return append(events, logging.InformedEvent(logging.Join, sender, incoming.GetNodeId()))
	}

	// A restarted node has the same key but a newer run. Its entry replaces the
	// old one whatever the old status was; entries about an older run are stale.
	existingRun, incomingRun := membership.Run(existing.GetNodeId()), membership.Run(incoming.GetNodeId())
	if incomingRun < existingRun {
		return events
	}
	if incomingRun > existingRun {
		return append(events, s.replaceRunLocked(sender, key, incoming))
	}

	// A LEFT entry is final within a run.
	if existingStatus == pb.MemberStatus_MEMBER_STATUS_LEFT {
		return events
	}

	now := time.Now()
	// In MP3 a failure detector may be wrong during a partition. A newer
	// heartbeat from the same run revives a retained FAILED member as well.
	if s.fixedGroup && existingStatus == pb.MemberStatus_MEMBER_STATUS_FAILED && incomingStatus == pb.MemberStatus_MEMBER_STATUS_ALIVE &&
		(incoming.GetHeartbeatCounter() > existing.GetHeartbeatCounter() || incoming.GetIncarnation() > existing.GetIncarnation()) {
		existing.HeartbeatCounter = incoming.GetHeartbeatCounter()
		existing.Incarnation = incoming.GetIncarnation()
		s.markAliveLocked(key, existing, now)
		delete(s.failedAt, key)
		return append(events, logging.InformedEvent(logging.Incarnation, sender, incoming.GetNodeId()))
	}

	// Heartbeat and status merge separately; a newer heartbeat refreshes the
	// timeout of an active member.
	if isActive(existing) && incoming.GetHeartbeatCounter() > existing.GetHeartbeatCounter() {
		s.lastHeartbeatTime[key] = now
		existing.HeartbeatCounter = incoming.GetHeartbeatCounter()
	}

	if !overrides(incoming, existing, s.protocol.GetSuspicion()) {
		return events
	}

	existing.Incarnation = incoming.GetIncarnation()
	var op logging.LogOperation
	switch incomingStatus {
	case pb.MemberStatus_MEMBER_STATUS_LEFT:
		s.markLeftLocked(key, existing, now)
		op = logging.Leave
	case pb.MemberStatus_MEMBER_STATUS_FAILED:
		s.markFailedLocked(key, existing, now)
		op = logging.Fail
	case pb.MemberStatus_MEMBER_STATUS_SUSPECTED:
		s.markSuspectedLocked(key, existing, now)
		op = logging.Suspect
	case pb.MemberStatus_MEMBER_STATUS_ALIVE:
		s.markAliveLocked(key, existing, now)
		op = logging.Incarnation
	}

	if existingStatus != incomingStatus {
		events = append(events, logging.InformedEvent(op, sender, incoming.GetNodeId()))
	}
	return events
}

// replaceRunLocked replaces the entry for key with incoming, which describes a
// newer run of the node, and returns the log event. The caller must hold s.mu.
func (s *MembershipServer) replaceRunLocked(sender *pb.NodeID, key membership.NodeKey, incoming *pb.MemberEntry) logging.Logger {
	now := time.Now()
	entry := membership.CloneMemberEntry(incoming)
	s.members[key] = entry
	s.lastHeartbeatTime[key] = now
	delete(s.failedAt, key)
	delete(s.suspectedAt, key)
	switch entry.GetStatus() {
	case pb.MemberStatus_MEMBER_STATUS_SUSPECTED:
		s.markSuspectedLocked(key, entry, now)
	case pb.MemberStatus_MEMBER_STATUS_FAILED:
		s.markFailedLocked(key, entry, now)
	case pb.MemberStatus_MEMBER_STATUS_LEFT:
		s.markLeftLocked(key, entry, now)
	}
	return logging.InformedEvent(logging.Join, sender, incoming.GetNodeId())
}

// overrides reports whether incoming's status replaces existing's:
// LEFT beats all, higher incarnation wins, and at equal incarnations
// SUSPECTED beats ALIVE. SUSPECTED is ignored without suspicion. Without
// suspicion, a FAILED report only overrides an active entry if its
// heartbeat is at least as new, since without SUSPECTED as a confirmation
// step a FAILED report carrying a strictly older heartbeat than one we've
// already seen ALIVE is stale (the node has since proven it was alive
// past that point) and must not clobber the newer ALIVE entry.
func overrides(incoming, existing *pb.MemberEntry, suspicion bool) bool {
	switch existing.GetStatus() {
	case pb.MemberStatus_MEMBER_STATUS_LEFT:
		return false
	case pb.MemberStatus_MEMBER_STATUS_FAILED:
		// LEFT comes from the node itself, so it can override FAILED.
		return incoming.GetStatus() == pb.MemberStatus_MEMBER_STATUS_LEFT
	}

	inc, exInc := incoming.GetIncarnation(), existing.GetIncarnation()
	switch incoming.GetStatus() {
	case pb.MemberStatus_MEMBER_STATUS_LEFT:
		return true
	case pb.MemberStatus_MEMBER_STATUS_FAILED:
		return suspicion || incoming.GetHeartbeatCounter() >= existing.GetHeartbeatCounter()
	case pb.MemberStatus_MEMBER_STATUS_SUSPECTED:
		return suspicion && (inc > exInc || (inc == exInc && existing.GetStatus() == pb.MemberStatus_MEMBER_STATUS_ALIVE))
	case pb.MemberStatus_MEMBER_STATUS_ALIVE:
		return inc > exInc
	}
	return false
}

// refuteLocked refutes a suspicion of this node by bumping its incarnation.
func (s *MembershipServer) refuteLocked(sender *pb.NodeID, incoming *pb.MemberEntry, events []logging.Logger) []logging.Logger {
	self, ok := s.members[membership.ToNodeKey(s.selfID)]
	if !ok || self.GetStatus() != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		return events
	}
	// Gossip about an earlier run of this node is stale.
	if membership.Run(incoming.GetNodeId()) != membership.Run(s.selfID) {
		return events
	}
	if incoming.GetStatus() != pb.MemberStatus_MEMBER_STATUS_SUSPECTED || incoming.GetIncarnation() < self.GetIncarnation() {
		return events
	}
	self.Incarnation = incoming.GetIncarnation() + 1
	return append(events, logging.SystemEvent(logging.Incarnation, "gossip from %s reports this node suspected; refuting with incarnation %d", membership.ToNodeKey(sender), self.GetIncarnation()))
}
