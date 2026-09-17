package main

import (
	"Distributed-Log-Querier/internal/pb"
	"context"
	"sync"

	"google.golang.org/grpc"
)

type MembershipTracker struct {
	statusMap map[Machine]bool
	mu        sync.Mutex
}

func (mt *MembershipTracker) GetAllMachines() []Machine {
	mt.mu.Lock()
	defer mt.mu.Unlock()
	machines := make([]Machine, 0, len(mt.statusMap))
	for machine, _ := range mt.statusMap {
		machines = append(machines, machine)
	}
	return machines
}

func (mt *MembershipTracker) GetMembers() []Machine {
	mt.mu.Lock()
	defer mt.mu.Unlock()
	members := make([]Machine, 0, len(mt.statusMap))
	for machine, alive := range mt.statusMap {
		if alive {
			members = append(members, machine)
		}
	}
	return members
}

// checkMembership sends a heartbeat to every machine being tracked
func (self *Machine) checkMembership(ctx context.Context, conns map[string]*grpc.ClientConn, tracker *MembershipTracker) {
	var (
		wg sync.WaitGroup
	)

	broadcast(ctx, conns, tracker.GetAllMachines(), self.ID, &wg,
		func(ctx context.Context, client pb.LogQueryServiceClient, sourceID string, destID string) (*pb.HeartbeatResponse, error) {
			return runGetHeartbeat(ctx, client, sourceID, destID)
		},
		func(m Machine, _ *pb.HeartbeatResponse, err error) {
			tracker.mu.Lock()
			defer tracker.mu.Unlock()
			tracker.statusMap[m] = err == nil
		},
	)

	wg.Wait()
}
