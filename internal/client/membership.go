package main

import (
	"Distributed-Log-Querier/internal/pb"
	"context"
	"sync"

	"google.golang.org/grpc"
)

// checkMembership sends a heartbeat to every machine other than selfID concurrently
func checkMembership(ctx context.Context, conns map[string]*grpc.ClientConn, machines []Machine, selfID string) map[string]bool {
	var (
		mu    sync.Mutex
		alive = make(map[string]bool)
	)

	broadcast(ctx, conns, machines, selfID,
		func(ctx context.Context, client pb.LogQueryServiceClient, sourceID string, destID string) (*pb.HeartbeatResponse, error) {
			return runGetHeartbeat(ctx, client, sourceID, destID)
		},
		func(m Machine, _ *pb.HeartbeatResponse, err error) {
			mu.Lock()
			defer mu.Unlock()
			alive[m.ID] = err == nil
		},
	)

	return alive
}
