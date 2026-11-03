package server

import (
	"context"
	"testing"
	"time"

	"MP3-Distributed-Key-Value-Store/mp2/api/pb"
	"MP3-Distributed-Key-Value-Store/mp2/internal/membership"
)

func newSuspicionServer() *MembershipServer {
	s := newTestServer()
	s.SetSuspicion(true)
	return s
}

var (
	peerID   = &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}
	senderID = &pb.NodeID{Ip: "127.0.0.1", Port: 9002, JoinedTimestamp: 3}
)

// gossipEntry delivers one entry about peerID from senderID.
func gossipEntry(t *testing.T, s *MembershipServer, status pb.MemberStatus, counter, incarnation uint32) {
	t.Helper()
	entry := &pb.MemberEntry{NodeId: peerID, Status: status, HeartbeatCounter: counter, Incarnation: incarnation}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: senderID, MemberEntries: []*pb.MemberEntry{entry}}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}
}

// --- Merge rules ---

func TestSuspectOverridesAliveAtSameIncarnation(t *testing.T) {
	s := newSuspicionServer()
	key := addMember(s, peerID, pb.MemberStatus_MEMBER_STATUS_ALIVE, 5)

	gossipEntry(t, s, pb.MemberStatus_MEMBER_STATUS_SUSPECTED, 5, 0)

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_SUSPECTED {
		t.Fatalf("expected Suspect(0) to override Alive(0), got %v", got)
	}
	if _, ok := s.suspectedAt[key]; !ok {
		t.Fatal("expected a gossiped suspicion to start the local suspicion timeout")
	}
	if len(s.SuspectHistory()) != 1 {
		t.Fatalf("expected the adopted suspicion to be recorded, got %v", s.SuspectHistory())
	}
}

func TestAliveAtSameIncarnationDoesNotClearSuspicion(t *testing.T) {
	s := newSuspicionServer()
	key := addMember(s, peerID, pb.MemberStatus_MEMBER_STATUS_SUSPECTED, 5)
	s.suspectedAt[key] = time.Now()

	gossipEntry(t, s, pb.MemberStatus_MEMBER_STATUS_ALIVE, 9, 0)

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_SUSPECTED {
		t.Fatalf("expected Alive(0) not to override Suspect(0), got %v", got)
	}
	if got := s.members[key].GetHeartbeatCounter(); got != 9 {
		t.Fatalf("expected the newer heartbeat to still be merged, got %d", got)
	}
}

func TestHigherIncarnationRefutesSuspicion(t *testing.T) {
	s := newSuspicionServer()
	key := addMember(s, peerID, pb.MemberStatus_MEMBER_STATUS_SUSPECTED, 5)
	s.suspectedAt[key] = time.Now()
	s.lastHeartbeatTime[key] = time.Now().Add(-2 * aliveToSuspectedTimeout)

	gossipEntry(t, s, pb.MemberStatus_MEMBER_STATUS_ALIVE, 5, 1)

	m := s.members[key]
	if m.GetStatus() != pb.MemberStatus_MEMBER_STATUS_ALIVE || m.GetIncarnation() != 1 {
		t.Fatalf("expected Alive(1) to refute Suspect(0), got %v inc=%d", m.GetStatus(), m.GetIncarnation())
	}
	if _, ok := s.suspectedAt[key]; ok {
		t.Fatal("expected the suspicion timeout to be cleared")
	}

	// The refutation restarts the timeout, so the member is not re-suspected at once.
	s.checkFailures()
	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected refuted member to stay ALIVE, got %v", got)
	}
}

func TestStaleSuspicionDoesNotOverrideNewerIncarnation(t *testing.T) {
	s := newSuspicionServer()
	key := addMember(s, peerID, pb.MemberStatus_MEMBER_STATUS_ALIVE, 5)
	s.members[key].Incarnation = 2

	gossipEntry(t, s, pb.MemberStatus_MEMBER_STATUS_SUSPECTED, 5, 1)

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected Suspect(1) not to override Alive(2), got %v", got)
	}
}

func TestFailedOverridesSuspected(t *testing.T) {
	s := newSuspicionServer()
	key := addMember(s, peerID, pb.MemberStatus_MEMBER_STATUS_SUSPECTED, 5)
	s.suspectedAt[key] = time.Now()

	gossipEntry(t, s, pb.MemberStatus_MEMBER_STATUS_FAILED, 5, 0)

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_FAILED {
		t.Fatalf("expected FAILED to override SUSPECTED, got %v", got)
	}
	if _, ok := s.suspectedAt[key]; ok {
		t.Fatal("expected suspectedAt to be cleared once FAILED")
	}
}

func TestFailedIsNotRefutedByHigherIncarnation(t *testing.T) {
	s := newSuspicionServer()
	key := addMember(s, peerID, pb.MemberStatus_MEMBER_STATUS_FAILED, 5)
	s.failedAt[key] = time.Now()

	gossipEntry(t, s, pb.MemberStatus_MEMBER_STATUS_ALIVE, 9, 3)

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_FAILED {
		t.Fatalf("expected a confirmed failure to be final, got %v", got)
	}
}

func TestSuspicionIgnoredWithoutSuspicionMode(t *testing.T) {
	s := newTestServer()
	key := addMember(s, peerID, pb.MemberStatus_MEMBER_STATUS_ALIVE, 5)

	gossipEntry(t, s, pb.MemberStatus_MEMBER_STATUS_SUSPECTED, 5, 0)

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected SUSPECTED gossip to be ignored under plain Gossip, got %v", got)
	}
}

// --- Refutation of our own suspicion ---

func TestSelfRefutesSuspicion(t *testing.T) {
	s := newSuspicionServer()
	selfKey := membership.ToNodeKey(s.selfID)

	rumor := &pb.MemberEntry{NodeId: s.selfID, Status: pb.MemberStatus_MEMBER_STATUS_SUSPECTED, Incarnation: 0}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: senderID, MemberEntries: []*pb.MemberEntry{rumor}}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}

	self := s.members[selfKey]
	if self.GetStatus() != pb.MemberStatus_MEMBER_STATUS_ALIVE || self.GetIncarnation() != 1 {
		t.Fatalf("expected self to stay ALIVE with incarnation 1, got %v inc=%d", self.GetStatus(), self.GetIncarnation())
	}
}

func TestSelfIgnoresStaleSuspicion(t *testing.T) {
	s := newSuspicionServer()
	selfKey := membership.ToNodeKey(s.selfID)
	s.members[selfKey].Incarnation = 3

	rumor := &pb.MemberEntry{NodeId: s.selfID, Status: pb.MemberStatus_MEMBER_STATUS_SUSPECTED, Incarnation: 2}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: senderID, MemberEntries: []*pb.MemberEntry{rumor}}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}

	if got := s.members[selfKey].GetIncarnation(); got != 3 {
		t.Fatalf("expected an already refuted suspicion to be ignored, incarnation went 3 -> %d", got)
	}
}

// --- State machine ---

func TestCheckFailuresSuspectsStaleMember(t *testing.T) {
	s := newSuspicionServer()
	key := addMember(s, peerID, pb.MemberStatus_MEMBER_STATUS_ALIVE, 5)
	s.lastHeartbeatTime[key] = time.Now().Add(-2 * aliveToSuspectedTimeout)

	s.checkFailures()

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_SUSPECTED {
		t.Fatalf("expected stale member to be SUSPECTED, got %v", got)
	}
	history := s.SuspectHistory()
	if len(history) != 1 || history[0].Node != key {
		t.Fatalf("expected the suspicion to be recorded, got %v", history)
	}
}

func TestSuspectedMemberIsNeverConfirmedFailedWithSuspicion(t *testing.T) {
	s := newSuspicionServer()
	key := addMember(s, peerID, pb.MemberStatus_MEMBER_STATUS_SUSPECTED, 5)

	s.suspectedAt[key] = time.Now().Add(-time.Hour)
	s.lastHeartbeatTime[key] = time.Now().Add(-time.Hour)
	s.checkFailures()

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_SUSPECTED {
		t.Fatalf("expected the member to stay SUSPECTED, got %v", got)
	}
}

func TestRestartedNodeReplacesSuspectedEntry(t *testing.T) {
	s := newSuspicionServer()
	key := addMember(s, peerID, pb.MemberStatus_MEMBER_STATUS_SUSPECTED, 5)
	s.suspectedAt[key] = time.Now()

	restarted := &pb.NodeID{Ip: peerID.Ip, Port: peerID.Port, JoinedTimestamp: peerID.JoinedTimestamp + 1}
	s.Merge(senderID, []*pb.MemberEntry{{NodeId: restarted, Status: pb.MemberStatus_MEMBER_STATUS_ALIVE}})

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected the restarted node to be ALIVE, got %v", got)
	}
	if _, ok := s.suspectedAt[key]; ok {
		t.Fatal("expected the suspicion to be cleared")
	}
}

func TestSuspicionIsTheDefaultProtocol(t *testing.T) {
	if s := NewMembershipServer("127.0.0.1", 9000, false, ""); !s.SuspicionEnabled() {
		t.Fatal("expected nodes to start with suspicion enabled")
	}
}

// --- Switching ---

func TestSwitchOffSuspicionRestoresSuspectedMembers(t *testing.T) {
	s := newSuspicionServer()
	key := addMember(s, peerID, pb.MemberStatus_MEMBER_STATUS_SUSPECTED, 5)
	s.suspectedAt[key] = time.Now()
	s.lastHeartbeatTime[key] = time.Now().Add(-2 * aliveToFailedTimeout)

	s.SetSuspicion(false)

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected SUSPECTED member to go back to ALIVE, got %v", got)
	}
	s.checkFailures()
	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected the switch to restart the timeout, got %v", got)
	}
}

func TestGossipCarriesProtocolSwitch(t *testing.T) {
	s := newTestServer()

	msg := &pb.GossipMessage{SenderNodeId: senderID, Protocol: &pb.Protocol{Suspicion: true, Version: 1}}
	if _, err := s.Gossip(context.Background(), msg); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}
	if !s.SuspicionEnabled() {
		t.Fatal("expected a newer protocol version to be adopted")
	}

	stale := &pb.GossipMessage{SenderNodeId: senderID, Protocol: &pb.Protocol{Suspicion: false, Version: 1}}
	if _, err := s.Gossip(context.Background(), stale); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}
	if !s.SuspicionEnabled() {
		t.Fatal("expected suspicion to win a tie between equal versions")
	}
}
