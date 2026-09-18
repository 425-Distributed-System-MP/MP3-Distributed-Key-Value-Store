package main

import (
	"Distributed-Log-Querier/internal/pb"
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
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

	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.Unavailable {
		t.Fatalf("Expected a gRPC Unavailable error, got: %v", err)
	}
}
