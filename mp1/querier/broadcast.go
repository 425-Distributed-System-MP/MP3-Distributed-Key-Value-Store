package querier

import (
	"context"
	"fmt"
	"sync"

	"MP2-Distributed-Group-Membership/mp1/internal/pb"
	"google.golang.org/grpc"
)

type broadcastOperation[T any] func(context.Context, pb.LogQueryServiceClient, string, string) (T, error)
type broadcastResult[T any] func(Target, T, error)

func broadcast[T any](
	ctx context.Context,
	conns map[string]*grpc.ClientConn,
	targets []Target,
	selfKey string,
	wg *sync.WaitGroup,
	operation broadcastOperation[T],
	result broadcastResult[T],
) {
	for _, machine := range targets {
		if machine.Key == selfKey {
			continue
		}

		wg.Add(1)
		go func(machine Target) {
			defer wg.Done()

			conn, ok := conns[machine.Key]
			if !ok {
				var zero T
				result(machine, zero, fmt.Errorf("no connection for %s (%s)", machine.Key, machine.Addr))
				return
			}

			client := pb.NewLogQueryServiceClient(conn)
			reqCtx, cancel := context.WithTimeout(ctx, requestTimeout)
			defer cancel()

			response, err := operation(reqCtx, client, selfKey, machine.Key)
			result(machine, response, err)
		}(machine)
	}
}
