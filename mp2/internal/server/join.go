package server

import (
	"context"
	"time"

	"MP2-Distributed-Group-Membership/mp2/api/pb"
	"MP2-Distributed-Group-Membership/mp2/internal/logging"
	"MP2-Distributed-Group-Membership/mp2/internal/membership"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *MembershipServer) Join(ctx context.Context, req *pb.JoinRequest) (*pb.JoinResponse, error) {
	newNode := req.GetNodeId()
	logging.LogSystem(logging.Info, "received join request from %s", membership.ToNodeKey(newNode))

	if !s.isIntroducer {
		logging.LogSystem(logging.Error, "rejecting join request from %s: this machine is not the introducer", membership.ToNodeKey(newNode))
		return nil, status.Error(codes.FailedPrecondition, "this machine is not the introducer")
	}

	s.mu.Lock()
	s.members[membership.ToNodeKey(newNode)] = membership.CloneMemberEntry(membership.NewMemberEntry(newNode))
	s.lastHeartbeatTime[membership.ToNodeKey(newNode)] = time.Now()
	s.mu.Unlock()

	entries := s.Members()

	logging.DetectedEvent(logging.Join, newNode).Log()

	s.mu.RLock()
	protocol := cloneProtocol(s.protocol)
	s.mu.RUnlock()

	return &pb.JoinResponse{Members: entries, DropRate: s.currentDropRate(), Protocol: protocol}, nil
}
