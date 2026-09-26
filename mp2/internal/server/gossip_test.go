package server

import (
	"context"
	"testing"
	"time"

	"MP2-Distributed-Group-Membership/mp2/api/pb"
	"MP2-Distributed-Group-Membership/mp2/internal/membership"
)

func newTestServer() *MembershipServer {
	return NewMembershipServer("127.0.0.1", 9000, true, "")
}

func TestJoinSeedsHeartbeatSoNewMemberIsNotImmediatelyFailed(t *testing.T) {
	s := newTestServer()
	newNode := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}

	if _, err := s.Join(context.Background(), &pb.JoinRequest{NodeId: newNode}); err != nil {
		t.Fatalf("Join returned error: %v", err)
	}

	key := membership.ToNodeKey(newNode)
	if _, ok := s.lastHeartbeatTime[key]; !ok {
		t.Fatalf("expected lastHeartbeatTime to be seeded for %s immediately after Join", key)
	}

	// A freshly joined member must not be flagged as failed before
	// failureTimeout has actually elapsed.
	s.checkFailures()
	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected newly joined member to stay ALIVE, got %v", got)
	}
}

func TestJoinRejectedWhenNotIntroducer(t *testing.T) {
	s := NewMembershipServer("127.0.0.1", 9000, false, "")

	_, err := s.Join(context.Background(), &pb.JoinRequest{NodeId: &pb.NodeID{Ip: "127.0.0.1", Port: 9001}})
	if err == nil {
		t.Fatal("expected Join to be rejected on a non-introducer, got nil error")
	}
}

func TestInitiateLeaveMarksSelfLeft(t *testing.T) {
	s := newTestServer()
	key := membership.ToNodeKey(s.selfID)
	before := s.members[key].GetHeartbeatCounter()

	s.InitiateLeave()

	entry := s.members[key]
	if entry.GetStatus() != pb.MemberStatus_MEMBER_STATUS_LEFT {
		t.Fatalf("expected self to be marked LEFT after leaving, got %v", entry.GetStatus())
	}
	if entry.GetHeartbeatCounter() <= before {
		t.Fatalf("expected heartbeat counter to advance so the departure outranks stale gossip, got %d", entry.GetHeartbeatCounter())
	}
}

func TestGossipedDepartureMarksMemberLeft(t *testing.T) {
	s := newTestServer()
	peer := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}
	key := membership.ToNodeKey(peer)
	s.members[key] = &pb.MemberEntry{NodeId: peer, Status: pb.MemberStatus_MEMBER_STATUS_ALIVE, HeartbeatCounter: 5}
	s.lastHeartbeatTime[key] = time.Now()

	left := &pb.MemberEntry{NodeId: peer, Status: pb.MemberStatus_MEMBER_STATUS_LEFT, HeartbeatCounter: 6}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: peer, MemberEntries: []*pb.MemberEntry{left}}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}
	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_LEFT {
		t.Fatalf("expected member to be LEFT after gossiped departure, got %v", got)
	}
}

// addMember inserts an entry directly into the server, bypassing Join/Gossip.
func addMember(s *MembershipServer, id *pb.NodeID, status pb.MemberStatus, counter uint32) membership.NodeKey {
	key := membership.ToNodeKey(id)
	s.members[key] = &pb.MemberEntry{NodeId: id, Status: status, HeartbeatCounter: counter}
	s.lastHeartbeatTime[key] = time.Now()
	return key
}

func TestCheckFailuresMarksStaleMemberFailed(t *testing.T) {
	s := newTestServer()
	key := addMember(s, &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}, pb.MemberStatus_MEMBER_STATUS_ALIVE, 1)
	s.lastHeartbeatTime[key] = time.Now().Add(-2 * failureTimeout)

	s.checkFailures()

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_FAILED {
		t.Fatalf("expected stale member to be FAILED, got %v", got)
	}
	if _, ok := s.failedAt[key]; !ok {
		t.Fatal("expected failedAt to be recorded when a member is marked FAILED")
	}
}

func TestCheckFailuresNeverMarksSelfFailed(t *testing.T) {
	s := newTestServer()
	selfKey := membership.ToNodeKey(s.selfID)
	s.lastHeartbeatTime[selfKey] = time.Now().Add(-2 * failureTimeout)

	s.checkFailures()

	if got := s.members[selfKey].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected self to stay ALIVE, got %v", got)
	}
}

func TestCheckFailuresRemovesFailedMemberAfterCleanup(t *testing.T) {
	s := newTestServer()
	key := addMember(s, &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}, pb.MemberStatus_MEMBER_STATUS_FAILED, 3)
	s.failedAt[key] = time.Now().Add(-2 * cleanupAfter)

	s.checkFailures()

	if _, ok := s.members[key]; ok {
		t.Fatal("expected FAILED member to be removed after cleanupAfter")
	}
	if _, ok := s.lastHeartbeatTime[key]; ok {
		t.Fatal("expected lastHeartbeatTime to be cleaned up with the member")
	}
	if _, ok := s.failedAt[key]; ok {
		t.Fatal("expected failedAt to be cleaned up with the member")
	}
}

func TestCheckFailuresKeepsRecentlyFailedMember(t *testing.T) {
	s := newTestServer()
	key := addMember(s, &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}, pb.MemberStatus_MEMBER_STATUS_FAILED, 3)
	s.failedAt[key] = time.Now()

	s.checkFailures()

	if _, ok := s.members[key]; !ok {
		t.Fatal("expected recently FAILED member to be kept so the failure can spread")
	}
}

func TestGossipAddsUnknownMember(t *testing.T) {
	s := newTestServer()
	sender := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}
	other := &pb.NodeID{Ip: "127.0.0.1", Port: 9002, JoinedTimestamp: 3}

	entry := &pb.MemberEntry{NodeId: other, Status: pb.MemberStatus_MEMBER_STATUS_ALIVE, HeartbeatCounter: 4}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: sender, MemberEntries: []*pb.MemberEntry{entry}}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}

	key := membership.ToNodeKey(other)
	if _, ok := s.members[key]; !ok {
		t.Fatal("expected unknown member to be added from gossip")
	}
	if _, ok := s.lastHeartbeatTime[key]; !ok {
		t.Fatal("expected lastHeartbeatTime to be seeded for a newly learned ALIVE member")
	}
}

func TestGossipAdvancingHeartbeatRefreshesMember(t *testing.T) {
	s := newTestServer()
	peer := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}
	key := addMember(s, peer, pb.MemberStatus_MEMBER_STATUS_ALIVE, 5)
	old := time.Now().Add(-time.Second)
	s.lastHeartbeatTime[key] = old

	entry := &pb.MemberEntry{NodeId: peer, Status: pb.MemberStatus_MEMBER_STATUS_ALIVE, HeartbeatCounter: 6}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: peer, MemberEntries: []*pb.MemberEntry{entry}}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}

	if got := s.members[key].GetHeartbeatCounter(); got != 6 {
		t.Fatalf("expected heartbeat counter 6, got %d", got)
	}
	if !s.lastHeartbeatTime[key].After(old) {
		t.Fatal("expected lastHeartbeatTime to be refreshed when the counter advances")
	}
}

func TestGossipIgnoresStaleHeartbeat(t *testing.T) {
	s := newTestServer()
	peer := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}
	key := addMember(s, peer, pb.MemberStatus_MEMBER_STATUS_FAILED, 10)

	// An old ALIVE report must not resurrect a member already known FAILED.
	stale := &pb.MemberEntry{NodeId: peer, Status: pb.MemberStatus_MEMBER_STATUS_ALIVE, HeartbeatCounter: 7}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: peer, MemberEntries: []*pb.MemberEntry{stale}}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_FAILED {
		t.Fatalf("expected stale gossip to be ignored, member is now %v", got)
	}
}

func TestGossipDoesNotOverwriteSelf(t *testing.T) {
	s := newTestServer()
	selfKey := membership.ToNodeKey(s.selfID)

	rumor := &pb.MemberEntry{NodeId: s.selfID, Status: pb.MemberStatus_MEMBER_STATUS_FAILED, HeartbeatCounter: 100}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}, MemberEntries: []*pb.MemberEntry{rumor}}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}

	if got := s.members[selfKey].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected gossip about self to be ignored, got %v", got)
	}
}

func TestGossipRoundDoesNothingAfterLeave(t *testing.T) {
	s := newTestServer()
	s.InitiateLeave()
	selfKey := membership.ToNodeKey(s.selfID)
	before := s.members[selfKey].GetHeartbeatCounter()

	s.gossipRound()

	if got := s.members[selfKey].GetHeartbeatCounter(); got != before {
		t.Fatalf("expected no heartbeat increments after leaving, counter went %d -> %d", before, got)
	}
}

func TestGossipRoundAdvancesOwnHeartbeat(t *testing.T) {
	s := newTestServer()
	selfKey := membership.ToNodeKey(s.selfID)
	before := s.members[selfKey].GetHeartbeatCounter()

	s.gossipRound()

	if got := s.members[selfKey].GetHeartbeatCounter(); got != before+1 {
		t.Fatalf("expected own heartbeat to advance by 1, got %d -> %d", before, got)
	}
}

// --- Rejoin: a restarted node reuses ip:port but has a newer joined_timestamp. ---

func TestNodeKeyDiffersAcrossRejoin(t *testing.T) {
	oldRun := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}
	newRun := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 9}
	if membership.ToNodeKey(oldRun) == membership.ToNodeKey(newRun) {
		t.Fatal("expected a rejoin with a newer timestamp to get a distinct key")
	}
}

func TestJoinSupersedesOlderRunOfSameAddress(t *testing.T) {
	t.Skip("pending partner: intended same-address rejoin rule")
	s := newTestServer()
	oldKey := addMember(s, &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}, pb.MemberStatus_MEMBER_STATUS_ALIVE, 8)
	newNode := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 9}

	if _, err := s.Join(context.Background(), &pb.JoinRequest{NodeId: newNode}); err != nil {
		t.Fatalf("Join returned error: %v", err)
	}

	if old, ok := s.members[oldKey]; ok && old.GetStatus() == pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatal("expected the old run to no longer be ALIVE after the address rejoined")
	}
	if got := s.members[membership.ToNodeKey(newNode)].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected the new run to be ALIVE, got %v", got)
	}
}

func TestGossipIgnoresOlderRunOfSameAddress(t *testing.T) {
	t.Skip("pending partner: intended same-address rejoin rule")
	s := newTestServer()
	newID := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 9}
	addMember(s, newID, pb.MemberStatus_MEMBER_STATUS_ALIVE, 1)
	oldID := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}

	stale := &pb.MemberEntry{NodeId: oldID, Status: pb.MemberStatus_MEMBER_STATUS_ALIVE, HeartbeatCounter: 50}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: newID, MemberEntries: []*pb.MemberEntry{stale}}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}

	if _, ok := s.members[membership.ToNodeKey(oldID)]; ok {
		t.Fatal("expected gossip about an older run of a known address to be ignored")
	}
}

func TestGossipNewerRunReplacesOlderOne(t *testing.T) {
	t.Skip("pending partner: intended same-address rejoin rule")
	s := newTestServer()
	oldID := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}
	oldKey := addMember(s, oldID, pb.MemberStatus_MEMBER_STATUS_ALIVE, 30)
	newID := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 9}

	fresh := &pb.MemberEntry{NodeId: newID, Status: pb.MemberStatus_MEMBER_STATUS_ALIVE, HeartbeatCounter: 1}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: newID, MemberEntries: []*pb.MemberEntry{fresh}}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}

	if got := s.members[membership.ToNodeKey(newID)].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected the new run to be ALIVE, got %v", got)
	}
	if old, ok := s.members[oldKey]; ok && old.GetStatus() == pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatal("expected the old run to no longer be ALIVE once a newer one is seen")
	}
}
