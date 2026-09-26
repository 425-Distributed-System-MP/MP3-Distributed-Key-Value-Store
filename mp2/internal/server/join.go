package server

import (
	"context"
	"log"
	"time"

	"github.com/425-Distributed-System-MP/MP2-Distributed-Group-Membership/api/pb"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *MembershipServer) Join(ctx context.Context, req *pb.JoinRequest) (*pb.JoinResponse, error) {
	newNode := req.GetNodeId()
	log.Printf("[join] received join request from %s", nodeKey(newNode))

	if !s.isIntroducer {
		log.Printf("[join] rejecting join request from %s: this machine is not the introducer", nodeKey(newNode))
		return nil, status.Error(codes.FailedPrecondition, "this machine is not the introducer")
	}

	s.mu.Lock()
	s.members[nodeKey(newNode)] = &pb.MemberEntry{
		NodeId: newNode,
		Status: pb.MemberStatus_MEMBER_STATUS_ALIVE,
	}
	s.lastHeartbeatTime[nodeKey(newNode)] = time.Now()
	s.mu.Unlock()

	entries := s.Members()

	log.Printf("[join] added %s to membership list (%d members total)", nodeKey(newNode), len(entries))

	return &pb.JoinResponse{Members: entries}, nil
}
