package main

import (
	"context"
	"Distributed-Log-Querier/internal/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"testing"
)

func TestGetHeartbeatNoServer(t *testing.T) {
	// create a gRPC client connection to the server
	conn, err := grpc.NewClient("localhost:8000", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("Failed to connect to gRPC server: %v", err)
	}
	defer conn.Close()

	// create a new LogQueryService client
	testClient := pb.NewLogQueryServiceClient(conn)

	// create a context for the request
	ctx := context.Background()
	sourceMachineId := "test-source-id"
	destMachineId := "test-dest-id"

	// call the GetHeartbeat method
	response, err := runGetHeartbeat(ctx, testClient, sourceMachineId, destMachineId)
	if err == nil {
		t.Fatalf("Expected error when calling GetHeartbeat with no server running, got: %v", response)
	}

	expectedErrMsg := "rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp 127.0.0.1:8000: connectex: No connection could be made because the target machine actively refused it.\""
	if err.Error() != expectedErrMsg {
		t.Fatalf("Expected error message: %s, got: %s", expectedErrMsg, err.Error())
	}
}

// TODO: Mock the server and test the client with a running server. 
// This will require setting up a mock gRPC server that implements the LogQueryService interface and responds to GetHeartbeat requests.