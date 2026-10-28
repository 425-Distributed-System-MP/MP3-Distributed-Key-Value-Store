package querier

import (
	"MP2-Distributed-Group-Membership/mp1/internal/pb"
	"MP2-Distributed-Group-Membership/mp1/internal/search"
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	requestTimeout = 3 * time.Second
)

// Target is a peer to send a query to: Key identifies it in the results and
// request metadata, Addr is the host:port its log query service listens on.
type Target struct {
	Key  string
	Addr string
}

func dialAll(targets []Target) map[string]*grpc.ClientConn {
	conns := make(map[string]*grpc.ClientConn, len(targets))
	for _, t := range targets {
		conn, err := grpc.NewClient(t.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Printf("failed to dial %s (%s): %v", t.Key, t.Addr, err)
			continue
		}
		conns[t.Key] = conn
	}
	return conns
}

type SearchResultMap struct {
	results map[string]*pb.SearchResult
	mu      sync.Mutex
}

// ValidateSearchParams checks a query and its flags before they are sent.
func ValidateSearchParams(query string, flags []string) error {
	return search.ValidateSearchParams(query, flags)
}

// Query greps the local log and every target's log, and returns the results
// keyed by selfKey / Target.Key. It returns nil if the query is invalid.
func Query(ctx context.Context, selfKey string, targets []Target, query string, flags []string) map[string]*pb.SearchResult {
	conns := dialAll(targets)
	defer func() {
		for _, c := range conns {
			err := c.Close()
			if err != nil {
				log.Printf("failed to close connection: %v", err)
			}
		}
	}()

	return grep(ctx, conns, targets, selfKey, &pb.SearchParams{
		Query: query,
		Flags: flags,
	})
}

// PrintResults prints each result followed by a per-file and total summary.
func PrintResults(searchResults map[string]*pb.SearchResult) {
	for machineId, machineResult := range searchResults {
		if machineResult == nil {
			continue
		}
		fmt.Printf("Found the following result for %+s:\n", machineId)
		fmt.Printf("Filename: %s \nLinecount: %d \nMatches:\n", machineResult.Filename, machineResult.LineCount)
		for _, log := range machineResult.Logs {
			fmt.Println(log)
		}
		fmt.Println()
	}

	// print summary
	var matchCount int

	fmt.Println("\n********** SUMMARY BELOW **********")
	for _, machineResult := range searchResults {
		if machineResult == nil {
			continue
		}
		matchCount += int(machineResult.LineCount)
		fmt.Printf("%s: %d lines\n", machineResult.Filename, machineResult.LineCount)

	}
	fmt.Printf("Total count: %d", matchCount)
	fmt.Println("\n********** SUMMARY ABOVE **********")
	fmt.Println()
}

func grep(ctx context.Context, conns map[string]*grpc.ClientConn, targets []Target, selfKey string, searchParams *pb.SearchParams) map[string]*pb.SearchResult {
	searchWg := sync.WaitGroup{}
	searchResults := SearchResultMap{
		mu:      sync.Mutex{},
		results: make(map[string]*pb.SearchResult),
	}

	// grep local file
	searchWg.Add(1)
	errChan := make(chan error, 1)
	go func() {
		defer searchWg.Done()
		localSearchResult, err := search.LocalSearch(searchParams.Query, searchParams.Flags)
		if err != nil {
			log.Printf("Cannot process search query: %v", err)
			errChan <- err
			return
		}
		searchResults.mu.Lock()
		searchResults.results[selfKey] = &localSearchResult
		searchResults.mu.Unlock()
		errChan <- nil
	}()

	if <-errChan != nil {
		fmt.Println("Received invalid request. Please try again.")
		return nil
	}

	// send distributed grep
	broadcastSearch(ctx, conns, targets, selfKey, searchParams, &searchResults, &searchWg)

	searchWg.Wait()
	return searchResults.results
}
