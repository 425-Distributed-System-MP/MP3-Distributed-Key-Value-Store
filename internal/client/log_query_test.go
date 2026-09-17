package main

import (
	"context"
	"fmt"
	"log"
	"reflect"
	"testing"

	"Distributed-Log-Querier/internal/pb"

	"google.golang.org/grpc"
)

// This tests the distributed log query end to end

func afterEach(conns map[string]*grpc.ClientConn) {
	//close all connections
	for _, c := range conns {
		err := c.Close()
		if err != nil {
			log.Printf("failed to close connection: %v", err)
		}
	}
}

func TestDistributedLogQuerier(t *testing.T) {
	testCases := []struct {
		name           string
		searchParams   *pb.SearchParams
		expectedResult map[string]*pb.SearchResult
	}{
		{
			name: "rare x one-log-only",
			searchParams: &pb.SearchParams{
				Query: `10/Feb/2024.*" 500`,
				Flags: []string{"-c", "-E"},
			},
			expectedResult: expectedResults([]int{4, 0, 0, 0, 0, 0, 0, 0, 0, 0}),
		},
		{
			name: "rare x some-logs",
			searchParams: &pb.SearchParams{
				Query: `appID=5352([^0-9]|$)`,
				Flags: []string{"-c", "-E"},
			},
			expectedResult: expectedResults([]int{3, 3, 0, 0, 3, 4, 6, 0, 4, 0}),
		},
		{
			name: "rare x all-logs",
			searchParams: &pb.SearchParams{
				Query: `appID=8018([^0-9]|$)`,
				Flags: []string{"-c", "-E"},
			},
			expectedResult: expectedResults([]int{9, 5, 5, 2, 4, 4, 1, 5, 4, 3}),
		},
		{
			name: "somewhat-frequent x one-log-only",
			searchParams: &pb.SearchParams{
				Query: `Feb/2024`,
				Flags: []string{"-c", "-E"},
			},
			expectedResult: expectedResults([]int{4835, 0, 0, 0, 0, 0, 0, 0, 0, 0}),
		},
		{
			name: "somewhat-frequent x some-logs",
			searchParams: &pb.SearchParams{
				Query: `2[2-9]/Jan/2024|3[01]/Jan/2024`,
				Flags: []string{"-c", "-E"},
			},
			expectedResult: expectedResults([]int{5224, 0, 0, 0, 0, 0, 14, 751, 0, 0}),
		},
		{
			name: "somewhat-frequent x all-logs",
			searchParams: &pb.SearchParams{
				Query: `" 500`,
				Flags: []string{"-c", "-E"},
			},
			expectedResult: expectedResults([]int{5722, 5413, 5436, 5459, 5434, 5405, 5354, 5464, 5317, 5231}),
		},
		{
			name: "frequent x all-logs",
			searchParams: &pb.SearchParams{
				Query: `" 200`,
				Flags: []string{"-c", "-E"},
			},
			expectedResult: expectedResults([]int{255103, 240999, 241952, 243984, 243974, 241604, 241213, 246935, 242852, 238660}),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			machine, tracker, err := LoadNewMachine()
			conns := dialAll(tracker.GetAllMachines())
			if err != nil {
				log.Fatalf("Failed to setup client process: %v", err)
			}
			ctx := context.Background()
			machine.checkMembership(ctx, conns, tracker)

			results := machine.grep(tracker, ctx, conns, tc.searchParams)

			if !reflect.DeepEqual(results, tc.expectedResult) {
				t.Errorf("Test assertion failed. Expected:\n%+v\nGot:\n%+v", tc.expectedResult, results)
			}

			afterEach(conns)
		})
	}
}

func expectedResults(counts []int) map[string]*pb.SearchResult {
	results := make(map[string]*pb.SearchResult, len(counts))
	for index, count := range counts {
		machineID := fmt.Sprintf("machine-%d", index+1)
		results[machineID] = &pb.SearchResult{
			Filename:  fmt.Sprintf("machine.%d.log", index+1),
			LineCount: int32(count),
		}
	}
	return results
}
