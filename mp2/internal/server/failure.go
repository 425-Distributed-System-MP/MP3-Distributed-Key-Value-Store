package server

import (
	"context"
	"time"

	"MP2-Distributed-Group-Membership/mp2/api/pb"
	"MP2-Distributed-Group-Membership/mp2/internal/client"
	"MP2-Distributed-Group-Membership/mp2/internal/logging"
	"MP2-Distributed-Group-Membership/mp2/internal/membership"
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
// garbage-collects entries that have been FAILED/LEFT long enough to have been
// gossiped around the group already. Logging and closing connections happen
// after the lock is released.
func (s *MembershipServer) checkFailures() {
	now := time.Now()
	var failed []*pb.NodeID
	var removed []membership.NodeKey

	s.mu.Lock()
	selfKey := membership.ToNodeKey(s.selfID)

	for key, m := range s.members {
		if key == selfKey {
			continue
		}

		switch m.GetStatus() {
		case pb.MemberStatus_MEMBER_STATUS_ALIVE:
			if now.Sub(s.lastHeartbeatTime[key]) > failureTimeout {
				m.Status = pb.MemberStatus_MEMBER_STATUS_FAILED
				s.failedAt[key] = now
				failed = append(failed, m.GetNodeId())
			}
		case pb.MemberStatus_MEMBER_STATUS_FAILED, pb.MemberStatus_MEMBER_STATUS_LEFT:
			if now.Sub(s.failedAt[key]) > cleanupAfter {
				delete(s.members, key)
				delete(s.lastHeartbeatTime, key)
				delete(s.failedAt, key)
				removed = append(removed, key)
			}
		}
	}
	s.mu.Unlock()

	for _, id := range failed {
		client.Evict(membership.NodeAddr(id))
		logging.DetectedEvent(logging.Fail, id).Log()
	}
	for _, key := range removed {
		logging.LogSystem(logging.Info, "removed %s from membership list", key)
	}
}
