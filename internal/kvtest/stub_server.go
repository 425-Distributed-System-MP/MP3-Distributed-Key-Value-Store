package kvtest

import (
	"context"

	"MP3-Distributed-Key-Value-Store/api/pb"
)

// replicaServer stands in for a replica's KV service: Query and Update over the
// store, answering with the node's own address and the record it holds.
type replicaServer struct {
	pb.UnimplementedKVServer

	addr  string
	store *memStore
}

func (s *replicaServer) Query(ctx context.Context, req *pb.QueryRequest) (*pb.ReplicaReply, error) {
	return &pb.ReplicaReply{NodeId: s.addr, Record: s.store.get(req.GetKey())}, nil
}

func (s *replicaServer) Update(ctx context.Context, req *pb.UpdateRequest) (*pb.ReplicaReply, error) {
	return &pb.ReplicaReply{NodeId: s.addr, Record: s.store.update(req.GetKey(), req.GetRecord())}, nil
}
