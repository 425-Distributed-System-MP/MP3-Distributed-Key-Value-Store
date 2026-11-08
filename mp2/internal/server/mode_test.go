package server

import (
	"context"
	"testing"

	"MP3-Distributed-Key-Value-Store/mp2/api/pb"
)

func newJoinedServer() *MembershipServer {
	return NewMembershipServer("127.0.0.1", 9000, false, "")
}

func TestNonIntroducerStartsWithUnknownMode(t *testing.T) {
	if level := newJoinedServer().ConsistencyLevel(); level != pb.ConsistencyLevel_CONSISTENCY_LEVEL_UNSPECIFIED {
		t.Fatalf("expected a non-introducer not to have a mode before joining, got %v", level)
	}
	if level := newTestServer().ConsistencyLevel(); level != pb.ConsistencyLevel_CONSISTENCY_LEVEL_STRONG {
		t.Fatalf("expected the introducer to start in Strong, got %v", level)
	}
}

func TestFirstModeLearnedDoesNotFireCallbackButChangesDo(t *testing.T) {
	s := newJoinedServer()
	var gotOld, gotNew pb.ConsistencyLevel
	calls := 0
	s.OnConsistencyChange(func(old, new pb.ConsistencyLevel) { gotOld, gotNew = old, new; calls++ })

	// A restarted node joining an Eventual group: learning Eventual is not a switch.
	s.AddInfoFromIntroducer(nil, nil, nil, &pb.ConsistencyMode{Level: pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL_NORR, Version: 1})
	if level := s.ConsistencyLevel(); level != pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL_NORR || calls != 0 {
		t.Fatalf("expected Eventual to be learned with no callback, got %v calls=%d", level, calls)
	}

	msg := &pb.GossipMessage{SenderNodeId: senderID, ConsistencyMode: &pb.ConsistencyMode{Level: pb.ConsistencyLevel_CONSISTENCY_LEVEL_STRONG, Version: 2}}
	for range 2 {
		if _, err := s.Gossip(context.Background(), msg); err != nil {
			t.Fatalf("Gossip returned error: %v", err)
		}
	}
	if calls != 1 || gotOld != pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL_NORR || gotNew != pb.ConsistencyLevel_CONSISTENCY_LEVEL_STRONG {
		t.Fatalf("expected one Eventual -> Strong callback, got %d calls (%v -> %v)", calls, gotOld, gotNew)
	}
}

func TestUnspecifiedModeIsNeverAdopted(t *testing.T) {
	s := newJoinedServer()
	_, msg := s.prepareGossipLocked()
	if msg.GetConsistencyMode().GetLevel() != pb.ConsistencyLevel_CONSISTENCY_LEVEL_UNSPECIFIED {
		t.Fatal("expected a node without a mode to send UNSPECIFIED")
	}

	other := newJoinedServer()
	if _, err := other.Gossip(context.Background(), msg); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}
	if level := other.ConsistencyLevel(); level != pb.ConsistencyLevel_CONSISTENCY_LEVEL_UNSPECIFIED {
		t.Fatalf("expected UNSPECIFIED not to be adopted, got %v", level)
	}
}

func TestStaleConsistencyModeIsIgnored(t *testing.T) {
	s := newTestServer()
	s.SetConsistencyLevel(pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL_NORR)
	s.SetConsistencyLevel(pb.ConsistencyLevel_CONSISTENCY_LEVEL_STRONG)

	stale := &pb.ConsistencyMode{Level: pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL_NORR, Version: 1}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: senderID, ConsistencyMode: stale}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}

	if level := s.ConsistencyLevel(); level != pb.ConsistencyLevel_CONSISTENCY_LEVEL_STRONG {
		t.Fatal("expected the older switch to lose to the newer one")
	}
}

func TestSettingTheCurrentLevelIsNotASwitch(t *testing.T) {
	s := newTestServer()
	calls := 0
	s.OnConsistencyChange(func(old, new pb.ConsistencyLevel) { calls++ })

	s.SetConsistencyLevel(pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL_NORR)
	s.SetConsistencyLevel(pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL_NORR)
	if version := s.ConsistencyVersion(); version != 1 || calls != 1 {
		t.Fatalf("expected one switch at version 1, got version %d and %d callbacks", version, calls)
	}
}

func TestRestoredConsistencyIsReplacedByANewerGroupMode(t *testing.T) {
	s := newTestServer()
	var gotOld, gotNew pb.ConsistencyLevel
	s.OnConsistencyChange(func(old, new pb.ConsistencyLevel) { gotOld, gotNew = old, new })

	s.RestoreConsistency(pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL_NORR, 3)
	if level, version := s.ConsistencyLevel(), s.ConsistencyVersion(); level != pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL_NORR || version != 3 {
		t.Fatalf("expected the restored mode, got %v at version %d", level, version)
	}

	newer := &pb.ConsistencyMode{Level: pb.ConsistencyLevel_CONSISTENCY_LEVEL_STRONG, Version: 4}
	if _, err := s.Gossip(context.Background(), &pb.GossipMessage{SenderNodeId: senderID, ConsistencyMode: newer}); err != nil {
		t.Fatalf("Gossip returned error: %v", err)
	}
	if gotOld != pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL_NORR || gotNew != pb.ConsistencyLevel_CONSISTENCY_LEVEL_STRONG {
		t.Fatalf("expected a change from the restored mode, got %v -> %v", gotOld, gotNew)
	}
}
