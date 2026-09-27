package server

import (
	"MP2-Distributed-Group-Membership/mp2/api/pb"
	"MP2-Distributed-Group-Membership/mp2/internal/logging"

	"google.golang.org/protobuf/proto"
)

// SetDropRate sets the receiver drop rate (percent) on this node as a new
// version, so gossip carries it to every other node.
func (s *MembershipServer) SetDropRate(rate float32) {
	s.mu.Lock()
	s.dropRate = &pb.DropRate{Rate: rate, Version: s.dropRate.GetVersion() + 1}
	current := cloneDropRate(s.dropRate)
	s.mu.Unlock()

	logging.LogSystem(logging.DropRate, "set to %.1f%% (version %d)", current.GetRate(), current.GetVersion())
}

// currentDropRate returns a copy of this node's drop rate and its version.
func (s *MembershipServer) currentDropRate() *pb.DropRate {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return cloneDropRate(s.dropRate)
}

// mergeDropRateLocked applies an incoming drop rate from gossip or a Join
// response to s.dropRate and reports whether it was adopted. The caller must
// hold s.mu and log an learned rate after releasing it.
func (s *MembershipServer) mergeDropRateLocked(incoming *pb.DropRate) bool {
	if incoming.GetVersion() > s.dropRate.GetVersion() {
		s.dropRate = cloneDropRate(incoming)
		return true
	}
	return false
}

func cloneDropRate(d *pb.DropRate) *pb.DropRate {
	if d == nil {
		return &pb.DropRate{}
	}
	return proto.Clone(d).(*pb.DropRate)
}
