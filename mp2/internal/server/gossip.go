package server

import (
	"context"
	"math/rand/v2"
	"time"

	"MP2-Distributed-Group-Membership/mp2/api/pb"
	"MP2-Distributed-Group-Membership/mp2/internal/client"
	"MP2-Distributed-Group-Membership/mp2/internal/logging"
	"MP2-Distributed-Group-Membership/mp2/internal/membership"
)

const (
	gossipInterval = 1 * time.Second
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
	return addrs, &pb.GossipMessage{SenderNodeId: s.selfID, MemberEntries: snapshot, DropRate: cloneDropRate(s.dropRate)}
}

// Gossip handles an incoming push from a peer. The drop rate it carries is
// merged before the drop decision, so rate changes reach every node even at
// high drop rates; the membership entries are then dropped with that rate.
func (s *MembershipServer) Gossip(ctx context.Context, req *pb.GossipMessage) (*pb.EmptyMessage, error) {
	senderId := req.GetSenderNodeId()

	s.mu.Lock()
	adopted := s.mergeDropRateLocked(req.GetDropRate())
	current := cloneDropRate(s.dropRate)
	s.mu.Unlock()

	if adopted {
		logging.LogSystem(logging.DropRate, "adopted %.1f%% (version %d) from %s", current.GetRate(), current.GetVersion(), membership.ToNodeKey(senderId))
	}

	if rand.Float32() < current.GetRate()/100 {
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
		return events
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

	// If the incoming entry is not newer, ignore it. A leaving node increments its
	// heartbeat when it marks itself LEFT, so its LEFT entry is always newer than
	// any copy of it still ALIVE or FAILED.
	if incoming.GetHeartbeatCounter() <= existing.GetHeartbeatCounter() {
		return events
	}

	// A LEFT entry is final.
	if existingStatus == pb.MemberStatus_MEMBER_STATUS_LEFT {
		return events
	}

	switch incomingStatus {
	case pb.MemberStatus_MEMBER_STATUS_LEFT:
		events = append(events, logging.InformedEvent(logging.Leave, sender, incoming.GetNodeId()))
		s.failedAt[key] = time.Now()
		s.members[key] = membership.CloneMemberEntry(incoming)
	case pb.MemberStatus_MEMBER_STATUS_ALIVE:
		if existingStatus == pb.MemberStatus_MEMBER_STATUS_FAILED {
			events = append(events, logging.InformedEvent(logging.Incarnation, sender, incoming.GetNodeId()))
		}
		s.lastHeartbeatTime[key] = time.Now()
		delete(s.failedAt, key)
		s.members[key] = membership.CloneMemberEntry(incoming)
	case pb.MemberStatus_MEMBER_STATUS_FAILED:
		if existingStatus == pb.MemberStatus_MEMBER_STATUS_ALIVE {
			events = append(events, logging.InformedEvent(logging.Fail, sender, incoming.GetNodeId()))
			s.failedAt[key] = time.Now()
			s.members[key] = membership.CloneMemberEntry(incoming)
		}
	}
	return events
}
