package main

import (
	"Distributed-Log-Querier/internal/pb"
	"context"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"log"
	"sync"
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

type SearchResultMap struct {
	results map[string]*pb.SearchResult
	mu      sync.Mutex
}

// send a search request to every machine other than selfID concurrently
func broadcastSearch(ctx context.Context, conns map[string]*grpc.ClientConn, machines []Machine, selfID string, params *pb.SearchParams) *SearchResultMap {
	resultMap := &SearchResultMap{results: make(map[string]*pb.SearchResult)}

	broadcast(ctx, conns, machines, selfID,
		func(ctx context.Context, client pb.LogQueryServiceClient, sourceID string, destID string) (*pb.SearchResponse, error) {
			return runGetSearch(ctx, client, sourceID, destID, params)
		},
		func(machine Machine, response *pb.SearchResponse, err error) {
			if err != nil || response == nil {
				return
			}

			resultMap.mu.Lock()
			defer resultMap.mu.Unlock()
			resultMap.results[machine.ID] = response.SearchResult
		},
	)

	return resultMap
}
