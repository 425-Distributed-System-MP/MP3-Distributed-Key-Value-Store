package main

import (
	"context"
	"Distributed-Log-Querier/internal/pb"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"testing"
	"net"
	"time"
)

func TestGetHeartbeat(t *testing.T) {
	grpcServer := grpc.NewServer()
	pb.RegisterLogQueryServiceServer(grpcServer, &logQueryServer{})
	lis, err := net.Listen("tcp", "localhost:8080")
	if err != nil {
		t.Fatalf("Failed to listen on port 8080: %v", err)
	}

	// Start the gRPC server in a separate goroutine
	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			t.Errorf("Failed to serve listener on localhost:8080: %v", err)
		}
	}()

	// create a gRPC client connection to the server
	conn, err := grpc.NewClient("localhost:8080", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("Failed to connect to gRPC server: %v", err)
	}
	defer conn.Close()

	// create a new LogQueryService client
	testClient := pb.NewLogQueryServiceClient(conn)

	// create a context for the request
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sourceMachineId := "test-source-id"
	destMachineId := "test-dest-id"

	// call the GetHeartbeat method
	response, err := testClient.GetHeartbeat(ctx, &pb.HeartbeatRequest{
		HeartbeatRequestMetadata: &pb.RequestMetadata{
			Id: uuid.New().String(),
			SourceMachineId: sourceMachineId,
			DestMachineId:   destMachineId,
		},
	})
	if err != nil {
		t.Fatalf("GetHeartbeat failed: %v", err)
	}

	// check if the response is not nil
	if response == nil {
		t.Fatalf("Expected non-nil response, got nil")
	}

	// check if the response metadata is not nil
	if response.GetHeartbeatResponseMetadata() == nil {
		t.Fatalf("Expected non-nil response metadata, got nil")
	}

}