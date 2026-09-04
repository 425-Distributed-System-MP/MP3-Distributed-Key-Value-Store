package internal

import (
	"context"
	"Distributed-Log-Querier/internal/pb"
)


type logQueryServer struct {
	pb.UnimplementedLogQueryServiceServer
}

func (s *logQueryServer) GetHeartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	panic("GetHeartbeat not implemented yet");
}

func (s *logQueryServer) GetSearch(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	panic("GetSearch not implemented yet");
}