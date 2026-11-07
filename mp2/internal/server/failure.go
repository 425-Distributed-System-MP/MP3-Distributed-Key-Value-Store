package server

import (
	"context"
	"time"

	"MP3-Distributed-Key-Value-Store/mp2/api/pb"
	"MP3-Distributed-Key-Value-Store/mp2/internal/client"
	"MP3-Distributed-Key-Value-Store/mp2/internal/membership"
	"MP3-Distributed-Key-Value-Store/mp2/logging"
)

const (
	checkInterval = 100 * time.Millisecond
	cleanupAfter  = 15 * time.Second

	// For Gossip (without suspicion)
	aliveToFailedTimeout = 2650 * time.Millisecond

	// For Gossip + Suspicion
	aliveToSuspectedTimeout = 1400 * time.Millisecond
)

func (s *MembershipServer) failureDetectionLoop(ctx context.Context) {
	ticker := time.NewTicker(checkInterval)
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
	var suspected, failed []*pb.NodeID
	var removed []membership.NodeKey

	s.mu.Lock()
	selfKey := membership.ToNodeKey(s.selfID)

	// have left the group, do not detect failures (nobody gossips to us anymore,
	// so every entry would go stale); join resets our own entry to ALIVE
	if self, ok := s.members[selfKey]; ok && self.GetStatus() == pb.MemberStatus_MEMBER_STATUS_LEFT {
		s.mu.Unlock()
		return
	}
	suspicion := s.protocol.GetSuspicion()

	for key, m := range s.members {
		if key == selfKey {
			continue
		}

		stale := now.Sub(s.lastHeartbeatTime[key])
		switch m.GetStatus() {
		case pb.MemberStatus_MEMBER_STATUS_ALIVE:
			if suspicion && stale > aliveToSuspectedTimeout {
				s.markSuspectedLocked(key, m, now)
				suspected = append(suspected, m.GetNodeId())
			} else if !suspicion && stale > aliveToFailedTimeout {
				s.markFailedLocked(key, m, now)
				failed = append(failed, m.GetNodeId())
			}
		case pb.MemberStatus_MEMBER_STATUS_SUSPECTED:
			// With suspicion a SUSPECTED member stays SUSPECTED until it refutes the
			// suspicion or restarts as a newer run; it is never confirmed FAILED.
			// Without suspicion, fall back to the plain heartbeat timeout.
			if !suspicion && stale > aliveToFailedTimeout {
				s.markFailedLocked(key, m, now)
				failed = append(failed, m.GetNodeId())
			}
		case pb.MemberStatus_MEMBER_STATUS_FAILED, pb.MemberStatus_MEMBER_STATUS_LEFT:
			if s.fixedGroup && m.GetStatus() == pb.MemberStatus_MEMBER_STATUS_FAILED {
				continue
			}
			if now.Sub(s.failedAt[key]) > cleanupAfter {
				delete(s.members, key)
				delete(s.lastHeartbeatTime, key)
				delete(s.failedAt, key)
				delete(s.suspectedAt, key)
				removed = append(removed, key)
			}
		}
	}
	s.mu.Unlock()

	for _, id := range suspected {
		logging.DetectedEvent(logging.Suspect, id).Log()
	}
	for _, id := range failed {
		client.Evict(membership.NodeAddr(id))
		logging.DetectedEvent(logging.Fail, id).Log()
	}
	for _, key := range removed {
		logging.LogSystem(logging.Info, "removed %s from membership list", key)
	}
}
