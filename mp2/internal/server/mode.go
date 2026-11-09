package server

import (
	"MP3-Distributed-Key-Value-Store/mp2/api/pb"
	"MP3-Distributed-Key-Value-Store/mp2/logging"

	"google.golang.org/protobuf/proto"
)

// initialConsistency is the mode a node starts with. The introducer starts the
// group in Strong at version 0; any other node has no mode (UNSPECIFIED) until
// it learns one from the introducer or gossip.
func initialConsistency(isIntroducer bool) *pb.ConsistencyMode {
	if isIntroducer {
		return &pb.ConsistencyMode{Level: pb.ConsistencyLevel_CONSISTENCY_LEVEL_STRONG}
	}
	return &pb.ConsistencyMode{}
}

// SetConsistencyLevel switches this node to level as a new version, so gossip
// carries the switch to every other node.
func (s *MembershipServer) SetConsistencyLevel(level pb.ConsistencyLevel) {
	s.mu.Lock()
	prev := s.consistency
	if isSet(prev) && prev.GetLevel() == level {
		s.mu.Unlock()
		return
	}
	s.consistency = &pb.ConsistencyMode{Level: level, Version: prev.GetVersion() + 1}
	current := cloneConsistencyMode(s.consistency)
	onChange := s.onModeChange
	s.mu.Unlock()

	logging.LogSystem(logging.Info, "consistency mode set to %s (version %d)", current.GetLevel(), current.GetVersion())
	if onChange != nil && isSet(prev) && prev.GetLevel() != level {
		onChange(prev.GetLevel(), level)
	}
}

// ConsistencyLevel returns this node's current consistency level, which is
// UNSPECIFIED until it has learned the mode.
func (s *MembershipServer) ConsistencyLevel() pb.ConsistencyLevel {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.consistency.GetLevel()
}

// ConsistencyVersion returns the version of the current mode; it grows with every
// switch.
func (s *MembershipServer) ConsistencyVersion() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.consistency.GetVersion()
}

// RestoreConsistency sets the mode a restarted node last applied, before it
// serves. It runs no callback; gossip replaces it with any later version.
func (s *MembershipServer) RestoreConsistency(level pb.ConsistencyLevel, version uint64) {
	s.mu.Lock()
	s.consistency = &pb.ConsistencyMode{Level: level, Version: version}
	s.mu.Unlock()
}

// OnConsistencyChange registers fn to run, outside the server's lock, each
// time the level changes: set here or adopted from gossip or a Join response.
// Learning the mode for the first time is not a change.
func (s *MembershipServer) OnConsistencyChange(fn func(old, new pb.ConsistencyLevel)) {
	s.mu.Lock()
	s.onModeChange = fn
	s.mu.Unlock()
}

// mergeConsistencyLocked applies an incoming mode from gossip or a Join
// response and reports whether it was adopted, with the mode it replaced. An
// UNSPECIFIED mode is never adopted. The caller must hold s.mu, then call
// announceConsistency after releasing it.
func (s *MembershipServer) mergeConsistencyLocked(incoming *pb.ConsistencyMode) (prev *pb.ConsistencyMode, adopted bool) {
	if !isSet(incoming) || (isSet(s.consistency) && !consistencyWins(incoming, s.consistency)) {
		return nil, false
	}
	prev = s.consistency
	s.consistency = cloneConsistencyMode(incoming)
	return prev, true
}

// announceConsistency logs an adopted mode and runs the change callback if the
// level differs from the one it replaced. It must be called without s.mu held.
func (s *MembershipServer) announceConsistency(prev *pb.ConsistencyMode, from string) {
	s.mu.RLock()
	current := cloneConsistencyMode(s.consistency)
	onChange := s.onModeChange
	s.mu.RUnlock()

	logging.LogSystem(logging.Info, "consistency mode adopted %s (version %d) from %s", current.GetLevel(), current.GetVersion(), from)
	if onChange != nil && isSet(prev) && prev.GetLevel() != current.GetLevel() {
		onChange(prev.GetLevel(), current.GetLevel())
	}
}

// isSet reports whether m holds a real mode rather than UNSPECIFIED.
func isSet(m *pb.ConsistencyMode) bool {
	return m.GetLevel() != pb.ConsistencyLevel_CONSISTENCY_LEVEL_UNSPECIFIED
}

func consistencyWins(incoming, current *pb.ConsistencyMode) bool {
	if incoming.GetVersion() != current.GetVersion() {
		// The later switch wins
		return incoming.GetVersion() > current.GetVersion()
	}
	// Same version but different levels, Strong wins
	return incoming.GetLevel() == pb.ConsistencyLevel_CONSISTENCY_LEVEL_STRONG && current.GetLevel() != incoming.GetLevel()
}

func cloneConsistencyMode(m *pb.ConsistencyMode) *pb.ConsistencyMode {
	if m == nil {
		return &pb.ConsistencyMode{}
	}
	return proto.Clone(m).(*pb.ConsistencyMode)
}
