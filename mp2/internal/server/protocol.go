package server

import (
	"time"

	"MP3-Distributed-Key-Value-Store/mp2/api/pb"
	"MP3-Distributed-Key-Value-Store/mp2/logging"

	"google.golang.org/protobuf/proto"
)

// defaultProtocol is the protocol every node starts with: Gossip+S, version 0.
func defaultProtocol() *pb.Protocol {
	return &pb.Protocol{Suspicion: true}
}

// SetSuspicion switches this node between Gossip and Gossip+S as a new
// version, so gossip carries the switch to every other node.
func (s *MembershipServer) SetSuspicion(enabled bool) {
	s.mu.Lock()
	s.applyProtocolLocked(&pb.Protocol{Suspicion: enabled, Version: s.protocol.GetVersion() + 1})
	current := cloneProtocol(s.protocol)
	s.mu.Unlock()

	logging.LogSystem(logging.Info, "protocol set to %s (version %d)", protocolName(current), current.GetVersion())
}

// SuspicionEnabled reports whether this node is running Gossip+S.
func (s *MembershipServer) SuspicionEnabled() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.protocol.GetSuspicion()
}

func (s *MembershipServer) mergeProtocolLocked(incoming *pb.Protocol) bool {
	if !protocolWins(incoming, s.protocol) {
		return false
	}
	s.applyProtocolLocked(incoming)
	return true
}

func protocolWins(incoming, current *pb.Protocol) bool {
	if incoming.GetVersion() != current.GetVersion() {
		// The later switch wins
		return incoming.GetVersion() > current.GetVersion()
	}
	// Same version but different modes, suspicion wins
	return incoming.GetSuspicion() && !current.GetSuspicion()
}

func (s *MembershipServer) applyProtocolLocked(p *pb.Protocol) {
	wasSuspicion := s.protocol.GetSuspicion()
	s.protocol = cloneProtocol(p)
	if !wasSuspicion || p.GetSuspicion() {
		return
	}

	// SUSPECTED members go back to ALIVE with a fresh timeout
	now := time.Now()
	for key, m := range s.members {
		if m.GetStatus() == pb.MemberStatus_MEMBER_STATUS_SUSPECTED {
			s.markAliveLocked(key, m, now)
		}
	}
}

func protocolName(p *pb.Protocol) string {
	if p.GetSuspicion() {
		return "suspect"
	}
	return "nosuspect"
}

func cloneProtocol(p *pb.Protocol) *pb.Protocol {
	if p == nil {
		return &pb.Protocol{}
	}
	return proto.Clone(p).(*pb.Protocol)
}
