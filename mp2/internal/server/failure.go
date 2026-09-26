package server

import (
	"context"
	"log"
	"time"

	"github.com/425-Distributed-System-MP/MP2-Distributed-Group-Membership/api/pb"
	"github.com/425-Distributed-System-MP/MP2-Distributed-Group-Membership/internal/client"
)

const (
	failureTimeout = 3 * time.Second
	cleanupAfter   = 15 * time.Second
)

func (s *MembershipServer) failureDetectionLoop(ctx context.Context) {
	ticker := time.NewTicker(failureTimeout / 3)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.checkFailures()
		}
	}
}

// checkFailures marks members whose heartbeat has gone stale as FAILED, and
// garbage-collects entries that have been FAILED long enough to have been
// gossiped around the group already.
func (s *MembershipServer) checkFailures() {
	now := time.Now()
	selfKey := nodeKey(s.selfID)

	s.mu.Lock()
	defer s.mu.Unlock()

	for key, m := range s.members {
		if key == selfKey {
			continue
		}

		switch m.GetStatus() {
		case pb.MemberStatus_MEMBER_STATUS_ALIVE:
			if now.Sub(s.lastHeartbeatTime[key]) > failureTimeout {
				m.Status = pb.MemberStatus_MEMBER_STATUS_FAILED
				s.failedAt[key] = now
				client.Evict(nodeAddr(m.GetNodeId()))
				log.Printf("[failure] detected failure of %s (no heartbeat for %s)", key, failureTimeout)
			}
		case pb.MemberStatus_MEMBER_STATUS_FAILED:
			if now.Sub(s.failedAt[key]) > cleanupAfter {
				delete(s.members, key)
				delete(s.lastHeartbeatTime, key)
				delete(s.failedAt, key)
				log.Printf("[failure] removed %s from membership list", key)
			}
		}
	}
}
