package server

import (
	"context"
	"log"
	"time"

	"github.com/425-Distributed-System-MP/MP2-Distributed-Group-Membership/api/pb"
	"github.com/425-Distributed-System-MP/MP2-Distributed-Group-Membership/internal/client"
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
	selfKey := nodeKey(s.selfID)
	self, ok := s.members[selfKey]

	// have left the group, do not gossip
	if ok && self.GetStatus() == pb.MemberStatus_MEMBER_STATUS_FAILED {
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
				log.Printf("[gossip] failed to gossip to %s: %v", addr, err)
			}
		}(peerAddr)
	}
}

// prepareGossipLocked picks the addresses of the next round-robin peers and snapshots the
// membership list into a gossip message. The caller must hold s.mu.
func (s *MembershipServer) prepareGossipLocked() ([]string, *pb.GossipMessage) {
	selfKey := nodeKey(s.selfID)

	alive := make([]string, 0, len(s.members))
	snapshot := make([]*pb.MemberEntry, 0, len(s.members))
	for key, m := range s.members {
		if m.GetStatus() == pb.MemberStatus_MEMBER_STATUS_ALIVE {
			snapshot = append(snapshot, m)
			if key != selfKey {
				alive = append(alive, key)
			}
		}
	}
	addrs := make([]string, 0, gossipFanout)
	for _, key := range s.nextPeersRoundRobin(alive) {
		addrs = append(addrs, nodeAddr(s.members[key].GetNodeId()))
	}
	return addrs, &pb.GossipMessage{SenderNodeId: s.selfID, MemberEntries: snapshot}
}

// Gossip handles an incoming push from a peer
func (s *MembershipServer) Gossip(ctx context.Context, req *pb.GossipMessage) (*pb.EmptyMessage, error) {
	selfKey := nodeKey(s.selfID)

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, incoming := range req.GetMemberEntries() {
		key := nodeKey(incoming.GetNodeId())
		if key == selfKey {
			continue
		}

		existing, known := s.members[key]
		if !known {
			if incoming.GetStatus() != pb.MemberStatus_MEMBER_STATUS_ALIVE {
				continue
			}
			s.members[key] = incoming
			s.lastHeartbeatTime[key] = time.Now()
			log.Printf("[gossip] learned new member %s from %s (members: %d)", key, nodeKey(req.GetSenderNodeId()), len(s.members))
			continue
		}

		// If the incoming entry is not newer, ignore it.
		if incoming.GetHeartbeatCounter() <= existing.GetHeartbeatCounter() {
			continue
		}

		if incoming.GetStatus() == pb.MemberStatus_MEMBER_STATUS_ALIVE {
			s.lastHeartbeatTime[key] = time.Now()
			delete(s.failedAt, key)
			s.members[key] = incoming
		} else if existing.GetStatus() == pb.MemberStatus_MEMBER_STATUS_ALIVE && incoming.GetStatus() == pb.MemberStatus_MEMBER_STATUS_FAILED {
			log.Printf("[gossip] %s reported as failed by %s", key, nodeKey(req.GetSenderNodeId()))
			s.failedAt[key] = time.Now()
			s.members[key] = incoming
		}
	}

	return &pb.EmptyMessage{}, nil
}
