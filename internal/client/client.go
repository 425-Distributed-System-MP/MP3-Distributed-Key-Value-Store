package main

import (
	"context"
	"Distributed-Log-Querier/internal/pb"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"log"
)

func runGetHeartbeat(ctx context.Context, client pb.LogQueryServiceClient, sourceMachineId string, destMachineId string) (*pb.HeartbeatResponse, error) {
	// Create a HeartbeatRequest with the provided source and destination machine IDs
	request := &pb.HeartbeatRequest{
		HeartbeatRequestMetadata: &pb.RequestMetadata{
			Id: uuid.New().String(),
			SourceMachineId: sourceMachineId,
			DestMachineId:   destMachineId,
		},
	}

	log.Printf("Sending heartbeat request: %+v", request)

	// Send the request to the server and wait for a response
	response, err := client.GetHeartbeat(ctx, request)
	if err != nil {
		log.Printf("Error occurred while sending heartbeat request: %v", err)
		// TODO: return LogQueryError with appropriate error code and message
		return nil, err
	}

	return response, nil
}

func main() {
	conn, err := grpc.NewClient("localhost:8080", grpc.WithTransportCredentials(insecure.NewCredentials()));
	if err != nil {
		log.Fatalf("fail to dial: %v", err);
	} else {
		log.Println("Successfully connected to the gRPC server.");
	}
	defer conn.Close()
	client := pb.NewLogQueryServiceClient(conn);

	// Example usage of runGetHeartbeat
	// this does not implement any membership or health tracking.
	ctx := context.Background();
	sourceMachineId := "machine-1";
	destMachineId := "machine-2";

	response, err := runGetHeartbeat(ctx, client, sourceMachineId, destMachineId);
	if err != nil {
		log.Fatalf("Failed to get heartbeat response: %v", err);
	}
	log.Printf("Received heartbeat response: %+v", response);
}
