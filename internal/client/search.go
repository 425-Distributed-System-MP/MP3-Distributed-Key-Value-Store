package main

import (
	"Distributed-Log-Querier/internal/pb"
	"context"
	"log"
	"sync"

	"github.com/google/uuid"
	"google.golang.org/grpc"
)

func runGetSearch(ctx context.Context, client pb.LogQueryServiceClient, sourceMachineId string, destMachineId string, params *pb.SearchParams) (*pb.SearchResponse, error) {
	request := &pb.SearchRequest{
		Params: params,
		SearchRequestMetadata: &pb.RequestMetadata{
			Id:              uuid.New().String(),
			SourceMachineId: sourceMachineId,
			DestMachineId:   destMachineId,
		},
	}

	log.Printf("Sending search request: %+v", request)

	response, err := client.GetSearch(ctx, request)
	if err != nil {
		log.Printf("Error occurred while sending heartbeat request: %v", err)
		return nil, err
	}

	return response, nil
}

// send a search request to every alive machine
func (self *Machine) broadcastSearch(ctx context.Context, conns map[string]*grpc.ClientConn, tracker *MembershipTracker, params *pb.SearchParams, resultMap *SearchResultMap, wg *sync.WaitGroup) {
	broadcast(ctx, conns, tracker.GetMembers(), self.ID, wg,
		func(ctx context.Context, client pb.LogQueryServiceClient, sourceID string, destID string) (*pb.SearchResponse, error) {
			return runGetSearch(ctx, client, sourceID, destID, params)
		},
		func(machine Machine, response *pb.SearchResponse, err error) {
			// What to do with err here?
			// need to deconstruct:
			// - if server error: mark machine as failed
			// - if grep error...
			if err != nil || response == nil {
				log.Printf("Invalid response from %s. \nError is: %+v \nResponse is: %+v", machine.ID, err, response)
				return
			}
			resultMap.mu.Lock()
			defer resultMap.mu.Unlock()
			resultMap.results[machine.ID] = response.SearchResult
		},
	)
}
