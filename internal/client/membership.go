package main

import (
	"Distributed-Log-Querier/internal/pb"
	"context"
	"fmt"
	"sync"

	"google.golang.org/grpc"
)

// checkMembership sends a heartbeat to every machine other than selfID concurrently
func checkMembership(ctx context.Context, conns map[string]*grpc.ClientConn, machines []Machine, selfID string) map[string]bool {
	var (
		mu    sync.Mutex
		alive = make(map[string]bool)
		wg    sync.WaitGroup
	)

	for _, m := range machines {
		if m.ID == selfID {
			continue
		}

		wg.Add(1)
		go func(m Machine) {
			defer wg.Done()

			// check connection
			conn, ok := conns[m.ID]
			if !ok {
				fmt.Printf("no connection for %s (%s)", m.ID, m.Address)
				mu.Lock()
				alive[m.ID] = false
				mu.Unlock()
				return
			}

			client := pb.NewLogQueryServiceClient(conn)
			reqCtx, cancel := context.WithTimeout(ctx, heartbeatTimeout)
			defer cancel()

			_, err := runGetHeartbeat(reqCtx, client, selfID, m.ID)

			mu.Lock()
			alive[m.ID] = err == nil
			mu.Unlock()
		}(m)
	}

	wg.Wait()
	return alive
}
