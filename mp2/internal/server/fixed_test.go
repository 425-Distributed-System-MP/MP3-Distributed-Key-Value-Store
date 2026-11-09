package server

import (
	"context"
	"testing"
	"time"

	"MP3-Distributed-Key-Value-Store/mp2/api/pb"
	"MP3-Distributed-Key-Value-Store/mp2/internal/membership"
)

func TestFixedGroupRetainsFailuresAndRevivesAfterPartition(t *testing.T) {
	s := newTestServer()
	if err := s.BootstrapFixedGroup([]string{"127.0.0.1:9000", "127.0.0.1:9001"}); err != nil {
		t.Fatal(err)
	}
	peer := &pb.NodeID{Ip: "127.0.0.1", Port: 9001, JoinedTimestamp: 2}
	s.Merge(peer, []*pb.MemberEntry{{NodeId: peer, Status: pb.MemberStatus_MEMBER_STATUS_ALIVE, HeartbeatCounter: 3}})
	key := membership.ToNodeKey(peer)
	s.markFailedLocked(key, s.members[key], time.Now().Add(-2*cleanupAfter))
	s.checkFailures()
	if _, ok := s.members[key]; !ok {
		t.Fatal("fixed member removed on failure")
	}
	_, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: peer, MemberEntries: []*pb.MemberEntry{{NodeId: peer, Status: pb.MemberStatus_MEMBER_STATUS_ALIVE, HeartbeatCounter: 4}}})
	if err != nil {
		t.Fatal(err)
	}
	if s.members[key].GetStatus() != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatal("new heartbeat did not revive retained failed member")
	}
}

func TestFixedGroupBootstrapsWithoutIntroducer(t *testing.T) {
	s := NewMembershipServer("127.0.0.1", 9001, false, "offline:9000")
	if err := s.BootstrapFixedGroup([]string{"127.0.0.1:9000", "127.0.0.1:9001"}); err != nil {
		t.Fatal(err)
	}
	if len(s.Members()) != 2 || s.ConsistencyLevel() != pb.ConsistencyLevel_CONSISTENCY_LEVEL_STRONG {
		t.Fatal("fixed group not bootstrapped")
	}
	if s.members[membership.ToNodeKey(s.selfID)].GetStatus() != pb.MemberStatus_MEMBER_STATUS_ALIVE {
		t.Fatal("self not alive")
	}
}
