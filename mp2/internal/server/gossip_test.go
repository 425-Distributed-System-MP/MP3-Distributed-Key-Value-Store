package server

import (
	"context"
	"testing"
	"time"

	"MP3-Distributed-Key-Value-Store/mp2/api/pb"
	"MP3-Distributed-Key-Value-Store/mp2/internal/membership"
)

func newTestServer() *MembershipServer {
	s := NewMembershipServer("127.0.0.1", 9000, true, "")
	// Most tests cover plain Gossip; the suspicion tests turn suspicion on.
	s.protocol = &pb.Protocol{}
	return s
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
	// aliveToFailedTimeout has actually elapsed.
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
	s.lastHeartbeatTime[key] = time.Now().Add(-2 * aliveToFailedTimeout)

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
	s.lastHeartbeatTime[selfKey] = time.Now().Add(-2 * aliveToFailedTimeout)

	s.checkFailures()

	if got := s.members[selfKey].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected self to stay ALIVE, got %v", got)
	}
}

func TestCheckFailuresRemovesFailedAndLeftMembersAfterCleanup(t *testing.T) {
	s := newTestServer()
	key := addMember(s, &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}, pb.MemberStatus_MEMBER_STATUS_LEFT, 3)
	s.failedAt[key] = time.Now().Add(-2 * cleanupAfter)
	failedKey := addMember(s, &pb.NodeID{Ip: "127.0.0.1", Port: 9002, JoinedTimestamp: 2}, pb.MemberStatus_MEMBER_STATUS_FAILED, 3)
	s.failedAt[failedKey] = time.Now().Add(-2 * cleanupAfter)

	s.checkFailures()

	if _, ok := s.members[failedKey]; ok {
		t.Fatal("expected FAILED member to be removed after cleanupAfter")
	}
	if _, ok := s.members[key]; ok {
		t.Fatal("expected LEFT member to be removed after cleanupAfter")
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

func TestNodeKeyIsSameAcrossRejoin(t *testing.T) {
	oldRun := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}
	newRun := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 9}
	if membership.ToNodeKey(oldRun) != membership.ToNodeKey(newRun) {
		t.Fatal("expected a restarted node to keep its key")
	}
}

func restartedEntry(status pb.MemberStatus) *pb.MemberEntry {
	return &pb.MemberEntry{NodeId: &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 9}, Status: status}
}

func TestNewerRunReplacesFailedEntry(t *testing.T) {
	s := newTestServer()
	key := addMember(s, &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}, pb.MemberStatus_MEMBER_STATUS_FAILED, 50)
	s.failedAt[key] = time.Now()
	sender := &pb.NodeID{Ip: "127.0.0.1", Port: 9002, JoinedTimestamp: 3}

	s.Merge(sender, []*pb.MemberEntry{restartedEntry(pb.MemberStatus_MEMBER_STATUS_ALIVE)})

	got := s.members[key]
	if got.GetStatus() != pb.MemberStatus_MEMBER_STATUS_ALIVE || got.GetHeartbeatCounter() != 0 || membership.Run(got.GetNodeId()) != 9 {
		t.Fatalf("expected the restarted node to be ALIVE in run 9 with a reset heartbeat, got %v", got)
	}
	if _, ok := s.failedAt[key]; ok {
		t.Fatal("expected failedAt to be cleared when the node is back")
	}
	if len(s.members) != 2 {
		t.Fatalf("expected one entry per node, got %d members", len(s.members))
	}
}

func TestNewerRunReplacesLeftEntry(t *testing.T) {
	s := newTestServer()
	key := addMember(s, &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}, pb.MemberStatus_MEMBER_STATUS_LEFT, 50)
	sender := &pb.NodeID{Ip: "127.0.0.1", Port: 9002, JoinedTimestamp: 3}

	s.Merge(sender, []*pb.MemberEntry{restartedEntry(pb.MemberStatus_MEMBER_STATUS_ALIVE)})

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected a rejoin to replace a LEFT entry, got %v", got)
	}
}

func TestOlderRunIsIgnored(t *testing.T) {
	s := newTestServer()
	key := addMember(s, &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 9}, pb.MemberStatus_MEMBER_STATUS_ALIVE, 0)
	sender := &pb.NodeID{Ip: "127.0.0.1", Port: 9002, JoinedTimestamp: 3}
	stale := &pb.MemberEntry{NodeId: &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}, Status: pb.MemberStatus_MEMBER_STATUS_FAILED, HeartbeatCounter: 50}

	s.Merge(sender, []*pb.MemberEntry{stale})

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected a FAILED report about an older run to be ignored, got %v", got)
	}
}

func TestGossipFromRestartedNodeIsAcceptedWhileOldRunIsFailed(t *testing.T) {
	s := newTestServer()
	key := addMember(s, &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}, pb.MemberStatus_MEMBER_STATUS_FAILED, 50)
	sender := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 9}

	msg := &pb.GossipMessage{SenderNodeId: sender, MemberEntries: []*pb.MemberEntry{restartedEntry(pb.MemberStatus_MEMBER_STATUS_ALIVE)}}
	if _, err := s.Gossip(context.Background(), msg); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected the restarted sender to be ALIVE, got %v", got)
	}
}

func TestGossipedFailureSpreadsWithEqualHeartbeat(t *testing.T) {
	s := newTestServer()
	peer := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}
	key := addMember(s, peer, pb.MemberStatus_MEMBER_STATUS_ALIVE, 5)

	// A third party reports FAILED with the last counter it saw, same as ours.
	failed := &pb.MemberEntry{NodeId: peer, Status: pb.MemberStatus_MEMBER_STATUS_FAILED, HeartbeatCounter: 5}
	sender := &pb.NodeID{Ip: "127.0.0.1", Port: 9002, JoinedTimestamp: 3}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: sender, MemberEntries: []*pb.MemberEntry{failed}}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_FAILED {
		t.Fatalf("expected gossiped FAILED to be adopted, got %v", got)
	}
	if _, ok := s.failedAt[key]; !ok {
		t.Fatal("expected failedAt to be recorded for a gossiped failure")
	}
}

func TestStaleFailedDoesNotOverrideNewerAliveWithoutSuspicion(t *testing.T) {
	s := newTestServer()
	peer := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}
	key := addMember(s, peer, pb.MemberStatus_MEMBER_STATUS_ALIVE, 10)

	// A third party reports FAILED built from an older heartbeat than the
	// newest one we've already seen ALIVE for this peer.
	failed := &pb.MemberEntry{NodeId: peer, Status: pb.MemberStatus_MEMBER_STATUS_FAILED, HeartbeatCounter: 5}
	sender := &pb.NodeID{Ip: "127.0.0.1", Port: 9002, JoinedTimestamp: 3}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: sender, MemberEntries: []*pb.MemberEntry{failed}}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatalf("expected stale FAILED to be rejected in favor of newer ALIVE, got %v", got)
	}
}

func TestFailedMemberIsNotResurrectedByNewerHeartbeat(t *testing.T) {
	s := newTestServer()
	peer := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}
	key := addMember(s, peer, pb.MemberStatus_MEMBER_STATUS_FAILED, 5)
	s.failedAt[key] = time.Now()

	alive := &pb.MemberEntry{NodeId: peer, Status: pb.MemberStatus_MEMBER_STATUS_ALIVE, HeartbeatCounter: 50}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: peer, MemberEntries: []*pb.MemberEntry{alive}}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_FAILED {
		t.Fatalf("expected a confirmed failure to stay FAILED, got %v", got)
	}
	if _, ok := s.failedAt[key]; !ok {
		t.Fatal("expected failedAt to be kept so the entry is still cleaned up")
	}
}

func TestLeaveOverridesFailed(t *testing.T) {
	s := newTestServer()
	peer := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}
	key := addMember(s, peer, pb.MemberStatus_MEMBER_STATUS_FAILED, 5)

	// The LEFT arrives gossipped by another member. gossips from a sender this
	// node marked FAILED is ignored, so the peer's own message would not reach
	// the merge.
	relay := &pb.NodeID{Ip: "127.0.0.1", Port: 9002, JoinedTimestamp: 3}
	left := &pb.MemberEntry{NodeId: peer, Status: pb.MemberStatus_MEMBER_STATUS_LEFT, HeartbeatCounter: 6}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: relay, MemberEntries: []*pb.MemberEntry{left}}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_LEFT {
		t.Fatalf("expected LEFT to override FAILED, got %v", got)
	}
}

func TestLeftMemberIgnoresFailedReport(t *testing.T) {
	s := newTestServer()
	peer := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}
	key := addMember(s, peer, pb.MemberStatus_MEMBER_STATUS_LEFT, 6)

	failed := &pb.MemberEntry{NodeId: peer, Status: pb.MemberStatus_MEMBER_STATUS_FAILED, HeartbeatCounter: 9}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: peer, MemberEntries: []*pb.MemberEntry{failed}}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}

	if got := s.members[key].GetStatus(); got != pb.MemberStatus_MEMBER_STATUS_LEFT {
		t.Fatalf("expected LEFT to be final, got %v", got)
	}
}
