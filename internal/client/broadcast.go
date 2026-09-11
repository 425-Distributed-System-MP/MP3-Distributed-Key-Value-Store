package main

import (
	"context"
	"fmt"
	"sync"

	"Distributed-Log-Querier/internal/pb"
	"google.golang.org/grpc"
)

type broadcastOperation[T any] func(context.Context, pb.LogQueryServiceClient, string, string) (T, error)
type broadcastResult[T any] func(Machine, T, error)

func broadcast[T any](
	ctx context.Context,
	conns map[string]*grpc.ClientConn,
	machines []Machine,
	selfID string,
	operation broadcastOperation[T],
	result broadcastResult[T],
) {
	var wg sync.WaitGroup

	for _, machine := range machines {
		if machine.ID == selfID {
			continue
		}

		wg.Add(1)
		go func(machine Machine) {
			defer wg.Done()

			conn, ok := conns[machine.ID]
			if !ok {
				var zero T
				result(machine, zero, fmt.Errorf("no connection for %s (%s)", machine.ID, machine.Address))
				return
			}

			client := pb.NewLogQueryServiceClient(conn)
			reqCtx, cancel := context.WithTimeout(ctx, heartbeatTimeout)
			defer cancel()

			response, err := operation(reqCtx, client, selfID, machine.ID)
			result(machine, response, err)
		}(machine)
	}

	wg.Wait()
}
