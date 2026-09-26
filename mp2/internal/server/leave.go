package server

import (
	"log"
	"sync"

	"github.com/425-Distributed-System-MP/MP2-Distributed-Group-Membership/api/pb"
	"github.com/425-Distributed-System-MP/MP2-Distributed-Group-Membership/internal/client"
)

// InitiateLeave is called locally when this machine wants to voluntarily leave the group.
func (s *MembershipServer) InitiateLeave() {
	s.mu.Lock()
	if self, ok := s.members[nodeKey(s.selfID)]; ok {
		self.Status = pb.MemberStatus_MEMBER_STATUS_FAILED
		self.HeartbeatCounter++
	}
	peers, msg := s.prepareGossipLocked()
	s.mu.Unlock()

	log.Printf("[leave] leaving the group, notifying %d peers", len(peers))
	var wg sync.WaitGroup
	for _, peerAddr := range peers {
		wg.Add(1)
		go func(addr string) {
			defer wg.Done()
			if err := client.SendGossip(addr, msg); err != nil {
				log.Printf("[leave] failed to notify %s: %v", addr, err)
			}
		}(peerAddr)
	}
	wg.Wait()
	client.CloseAll()
}
