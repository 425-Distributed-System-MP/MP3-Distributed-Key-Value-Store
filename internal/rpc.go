package mp3

import (
	"context"
	"crypto/rand"
	"os"

	"MP3-Distributed-Key-Value-Store/api/pb"
	"MP3-Distributed-Key-Value-Store/internal/replication"
	"MP3-Distributed-Key-Value-Store/internal/transport"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type rpcServer struct {
	pb.UnimplementedKVServer
	c *Coordinator
}

func (c *Coordinator) Register(server *grpc.Server) { pb.RegisterKVServer(server, &rpcServer{c: c}) }

func (s *rpcServer) Query(ctx context.Context, req *pb.QueryRequest) (*pb.ReplicaReply, error) {
	r, err := s.c.Query(ctx, req.GetKey(), req.GetRingDigest())
	if err != nil {
		return nil, err
	}
	return &pb.ReplicaReply{NodeId: r.Node, Record: transport.ToProto(r.Record)}, nil
}

func (s *rpcServer) Update(ctx context.Context, req *pb.UpdateRequest) (*pb.ReplicaReply, error) {
	if req.GetRecord() == nil {
		return nil, status.Error(codes.InvalidArgument, "missing record")
	}
	r, err := s.c.Update(ctx, req.GetKey(), req.GetRingDigest(), transport.FromProto(req.GetRecord()))
	if err != nil {
		return nil, err
	}
	return &pb.ReplicaReply{NodeId: r.Node, Record: transport.ToProto(r.Record)}, nil
}

func (s *rpcServer) Put(ctx context.Context, req *pb.OperationRequest) (*pb.OperationReply, error) {
	r, err := s.c.Put(ctx, req.GetKey(), req.GetValue())
	return operationReply(r, err)
}

func (s *rpcServer) Get(ctx context.Context, req *pb.OperationRequest) (*pb.OperationReply, error) {
	r, err := s.c.Get(ctx, req.GetKey())
	return operationReply(r, err)
}

func (s *rpcServer) DemoPut(ctx context.Context, req *pb.OperationRequest) (*pb.OperationReply, error) {
	if err := replication.CheckKey(req.GetKey()); err != nil {
		return nil, err
	}
	value := make([]byte, 1024)
	if _, err := rand.Read(value); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	f, err := os.CreateTemp("", "mp3-multiput-")
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	defer os.Remove(f.Name())
	_, writeErr := f.Write(value)
	closeErr := f.Close()
	if writeErr != nil || closeErr != nil {
		return nil, status.Errorf(codes.Internal, "create multiput input: %v %v", writeErr, closeErr)
	}
	value, err = os.ReadFile(f.Name())
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	r, err := s.c.Put(ctx, req.GetKey(), value)
	return operationReply(r, err)
}

func operationReply(r replication.Result, err error) (*pb.OperationReply, error) {
	if err != nil {
		return nil, err
	}
	return &pb.OperationReply{Record: transport.ToProto(r.Record), KeyId: r.KeyID, Acknowledgers: r.Acknowledgers}, nil
}
