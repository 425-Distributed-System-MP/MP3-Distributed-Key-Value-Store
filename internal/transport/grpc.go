// Package transport is the gRPC client for the replica protocol.
package transport

import (
	"context"
	"sync"

	"MP3-Distributed-Key-Value-Store/api/pb"
	"MP3-Distributed-Key-Value-Store/internal/replication"
	"MP3-Distributed-Key-Value-Store/internal/store"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// GRPC calls other nodes' KV services.
type GRPC struct{ connections sync.Map }

func (t *GRPC) client(addr string) (pb.KVClient, error) {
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
func (t *GRPC) Close() {
	t.connections.Range(func(_, v any) bool { v.(*grpc.ClientConn).Close(); return true })
}

func (t *GRPC) Query(ctx context.Context, addr, key, digest string) (replication.Reply, error) {
	client, err := t.client(addr)
	if err != nil {
		return replication.Reply{}, err
	}
	reply, err := client.Query(ctx, &pb.QueryRequest{Key: key, RingDigest: digest})
	if err != nil {
		return replication.Reply{}, err
	}
	return replication.Reply{Node: reply.GetNodeId(), Record: FromProto(reply.GetRecord())}, nil
}

func (t *GRPC) Update(ctx context.Context, addr, key, digest string, r store.Record) (replication.Reply, error) {
	client, err := t.client(addr)
	if err != nil {
		return replication.Reply{}, err
	}
	reply, err := client.Update(ctx, &pb.UpdateRequest{Key: key, RingDigest: digest, Record: ToProto(r)})
	if err != nil {
		return replication.Reply{}, err
	}
	return replication.Reply{Node: reply.GetNodeId(), Record: FromProto(reply.GetRecord())}, nil
}

// DemoPut asks the node at addr to put a random 1 KiB value under key.
func (t *GRPC) DemoPut(ctx context.Context, addr, key string) (replication.Result, error) {
	client, err := t.client(addr)
	if err != nil {
		return replication.Result{}, err
	}
	r, err := client.DemoPut(ctx, &pb.OperationRequest{Key: key})
	if err != nil {
		return replication.Result{}, err
	}
	return replication.Result{Record: FromProto(r.GetRecord()), KeyID: r.GetKeyId(), Acknowledgers: r.GetAcknowledgers()}, nil
}

func ToProto(r store.Record) *pb.Record {
	return &pb.Record{Found: r.Found, Value: r.Value, Version: &pb.Version{Counter: r.Version.Counter, Writer: r.Version.Writer}}
}

func FromProto(r *pb.Record) store.Record {
	return store.Record{Found: r.GetFound(), Value: r.GetValue(), Version: store.Version{Counter: r.GetVersion().GetCounter(), Writer: r.GetVersion().GetWriter()}}
}
