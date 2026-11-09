package mp3

import (
	"context"
	"crypto/rand"
	"os"
	"sync"

	"MP3-Distributed-Key-Value-Store/api/pb"
	"MP3-Distributed-Key-Value-Store/internal/store"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type GRPCTransport struct{ connections sync.Map }

func (t *GRPCTransport) client(addr string) (pb.KVClient, error) {
	if conn, ok := t.connections.Load(addr); ok {
		return pb.NewKVClient(conn.(*grpc.ClientConn)), nil
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	actual, loaded := t.connections.LoadOrStore(addr, conn)
	if loaded {
		conn.Close()
	}
	return pb.NewKVClient(actual.(*grpc.ClientConn)), nil
}

// Close must be called after coordinator requests and their propagation finish.
func (t *GRPCTransport) Close() {
	t.connections.Range(func(_, v any) bool { v.(*grpc.ClientConn).Close(); return true })
}

func (t *GRPCTransport) Query(ctx context.Context, addr, key, digest string) (Reply, error) {
	client, err := t.client(addr)
	if err != nil {
		return Reply{}, err
	}
	reply, err := client.Query(ctx, &pb.QueryRequest{Key: key, RingDigest: digest})
	if err != nil {
		return Reply{}, err
	}
	return Reply{Node: reply.GetNodeId(), Record: fromProto(reply.GetRecord())}, nil
}

func (t *GRPCTransport) Update(ctx context.Context, addr, key, digest string, r store.Record) (Reply, error) {
	client, err := t.client(addr)
	if err != nil {
		return Reply{}, err
	}
	reply, err := client.Update(ctx, &pb.UpdateRequest{Key: key, RingDigest: digest, Record: toProto(r)})
	if err != nil {
		return Reply{}, err
	}
	return Reply{Node: reply.GetNodeId(), Record: fromProto(reply.GetRecord())}, nil
}

func (t *GRPCTransport) DemoPut(ctx context.Context, addr, key string) (Result, error) {
	client, err := t.client(addr)
	if err != nil {
		return Result{}, err
	}
	r, err := client.DemoPut(ctx, &pb.OperationRequest{Key: key})
	if err != nil {
		return Result{}, err
	}
	return Result{Record: fromProto(r.GetRecord()), KeyID: r.GetKeyId(), Acknowledgers: r.GetAcknowledgers()}, nil
}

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
	return &pb.ReplicaReply{NodeId: r.Node, Record: toProto(r.Record)}, nil
}

func (s *rpcServer) Update(ctx context.Context, req *pb.UpdateRequest) (*pb.ReplicaReply, error) {
	if req.GetRecord() == nil {
		return nil, status.Error(codes.InvalidArgument, "missing record")
	}
	r, err := s.c.Update(ctx, req.GetKey(), req.GetRingDigest(), fromProto(req.GetRecord()))
	if err != nil {
		return nil, err
	}
	return &pb.ReplicaReply{NodeId: r.Node, Record: toProto(r.Record)}, nil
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
	if err := s.c.check(req.GetKey()); err != nil {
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

func operationReply(r Result, err error) (*pb.OperationReply, error) {
	if err != nil {
		return nil, err
	}
	return &pb.OperationReply{Record: toProto(r.Record), KeyId: r.KeyID, Acknowledgers: r.Acknowledgers}, nil
}

func toProto(r store.Record) *pb.Record {
	return &pb.Record{Found: r.Found, Value: r.Value, Version: &pb.Version{Counter: r.Version.Counter, Writer: r.Version.Writer}}
}

func fromProto(r *pb.Record) store.Record {
	return store.Record{Found: r.GetFound(), Value: r.GetValue(), Version: store.Version{Counter: r.GetVersion().GetCounter(), Writer: r.GetVersion().GetWriter()}}
}
