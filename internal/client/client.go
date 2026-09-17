package main

import (
	"Distributed-Log-Querier/internal/pb"
	"Distributed-Log-Querier/internal/search"
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	heartbeatInterval = 2 * time.Second
	heartbeatTimeout  = 3 * time.Second
)

func dialAll(machines []Machine) map[string]*grpc.ClientConn {
	conns := make(map[string]*grpc.ClientConn, len(machines))
	for _, m := range machines {
		conn, err := grpc.NewClient(m.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Printf("failed to dial %s (%s): %v", m.ID, m.Address, err)
			continue
		}
		conns[m.ID] = conn
	}
	return conns
}

func runGetHeartbeat(ctx context.Context, client pb.LogQueryServiceClient, sourceMachineId string, destMachineId string) (*pb.HeartbeatResponse, error) {
	// Create a HeartbeatRequest with the provided source and destination machine IDs
	request := &pb.HeartbeatRequest{
		HeartbeatRequestMetadata: &pb.RequestMetadata{
			Id:              uuid.New().String(),
			SourceMachineId: sourceMachineId,
			DestMachineId:   destMachineId,
		},
	}

	log.Printf("Sending heartbeat request: %+v", request)

	// Send the request to the server and wait for a response
	response, err := client.GetHeartbeat(ctx, request)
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

func main() {
	machine, tracker, err := LoadNewMachine()
	if err != nil {
		log.Fatalf("Failed to setup client process: %v", err)
	}

	// sleep 30 seconds to allow all machines to start up
	log.Printf("Sleeping for 30 seconds to allow all machines to start up...")
	time.Sleep(30 * time.Second)
	log.Printf("Starting membership check...")

	// create connections to all machines
	conns := dialAll(tracker.GetAllMachines())
	defer func() {
		for _, c := range conns {
			err := c.Close()
			if err != nil {
				log.Printf("failed to close connection: %v", err)
			}
		}
	}()

	ctx := context.Background()

	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	machine.checkMembership(ctx, conns, tracker)
	log.Printf("Alive machines: %v\n", tracker.GetMembers())

	go func() {
		for range ticker.C {
			machine.checkMembership(ctx, conns, tracker)
			log.Printf("Alive machines: %v\n", tracker.GetMembers())
		}
	}()

	// Accept and sends search requests to all live machines after the first membership round completes.
	machine.startGrep(tracker, ctx, conns)
}

func (self *Machine) startGrep(tracker *MembershipTracker, ctx context.Context, conns map[string]*grpc.ClientConn) {
	// Get search params from user
	queue := make(chan *pb.SearchParams, 1)
	defer close(queue)
	scanner := bufio.NewScanner(os.Stdin)
	for {
		err := getUserinput(scanner, queue)
		if err == io.EOF {
			log.Println("Closing input stream")
			break
		}
		if err != nil {
			log.Printf("Received invalid parameters, please try again: %v", err)
			continue
		}

		searchParams := <-queue
		
		searchResults := self.grep(tracker, ctx, conns, searchParams)

		if searchResults == nil {
			continue
		}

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
}

func (self *Machine) grep(tracker *MembershipTracker, ctx context.Context, conns map[string]*grpc.ClientConn, searchParams *pb.SearchParams) map[string]*pb.SearchResult{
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
		searchResults.results[self.ID] = &localSearchResult
		searchResults.mu.Unlock()
		errChan <- nil
	}()

	if <-errChan != nil {
		fmt.Println("Received invalid request. Please try again.")
		return nil
	}

	// send distributed grep
	self.broadcastSearch(ctx, conns, tracker, searchParams, &searchResults, &searchWg)

	searchWg.Wait()
	return searchResults.results
}

func getUserinput(scanner *bufio.Scanner, queue chan<- *pb.SearchParams) error {
	var (
		query string
		flags []string
	)
	fmt.Println("Enter the string/query to search (Press Enter to continue, or type :q to cancel):")
	if scanner.Scan() {
		query = scanner.Text()
	} else {
		return io.EOF
	}

	if query == ":q" {
		return io.EOF
	}

	fmt.Println("Enter the flags to include in the search (Press Enter to continue):")
	if scanner.Scan() {
		flags = strings.Fields(scanner.Text())
	} else {
		return io.EOF
	}

	if err := search.ValidateSearchParams(query, flags); err != nil {
		return err
	}

	queue <- &pb.SearchParams{
		Query: query,
		Flags: flags,
	}
	return nil
}
