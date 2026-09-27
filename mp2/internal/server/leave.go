package server

import (
	"sync"

	"MP2-Distributed-Group-Membership/mp2/api/pb"
	"MP2-Distributed-Group-Membership/mp2/internal/client"
	"MP2-Distributed-Group-Membership/mp2/internal/logging"
	"MP2-Distributed-Group-Membership/mp2/internal/membership"
)

// InitiateLeave is called locally when this machine wants to voluntarily leave the group.
func (s *MembershipServer) InitiateLeave() {
	s.mu.Lock()
	self, ok := s.members[membership.ToNodeKey(s.selfID)]
	if ok {
		self.Status = pb.MemberStatus_MEMBER_STATUS_LEFT
		self.HeartbeatCounter++
	}
	peers, _ := s.prepareGossipLocked()
	selfID := s.selfID
	msg := &pb.GossipMessage{SenderNodeId: selfID, DropRate: s.dropRate}
	if ok {
		msg.MemberEntries = []*pb.MemberEntry{membership.CloneMemberEntry(self)}
	}
	s.mu.Unlock()

	logging.DetectedEvent(logging.Leave, selfID).Log()
	var wg sync.WaitGroup
	for _, peerAddr := range peers {
		wg.Add(1)
		go func(addr string) {
			defer wg.Done()
			if err := client.SendGossip(addr, msg); err != nil {
				logging.LogSystem(logging.Error, "failed to notify %s of leave: %v", addr, err)
			}
		}(peerAddr)
	}
	wg.Wait()
	client.CloseAll()
}
