package main

import (
	"context"
	"Distributed-Log-Querier/internal/pb"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"log"
	"net"
)


type logQueryServer struct {
	pb.UnimplementedLogQueryServiceServer
}

func (s *logQueryServer) GetHeartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	// when a heartbeat request is received, we should respond accordingly
	// a successful response is enough to indicate that the machine is alive and healthy.
	// destructure the request to get the source machine id and dest machine id
	log.Printf("Received heartbeat request: %+v", req)
	metadata := req.GetHeartbeatRequestMetadata()
	srcMachineID := metadata.GetSourceMachineId()
	destMachineID := metadata.GetDestMachineId()

	return &pb.HeartbeatResponse{HeartbeatResponseMetadata: &pb.RequestMetadata{
		Id: uuid.New().String(),
		SourceMachineId:   srcMachineID,
		DestMachineId:     destMachineID,
	}}, nil
}

func (s *logQueryServer) GetSearch(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	panic("GetSearch not implemented yet");
}


func main() {
	// Create a new gRPC server
	grpcServer := grpc.NewServer();

	// Listen on a specific port
	lis, err := net.Listen("tcp", "localhost:8080");
	if err != nil {
		log.Fatalf("Failed to listen on port 8080: %v", err);
	} else {
		log.Println("Listening on port 8080");
	}

	// Register the log query service with the gRPC server
	pb.RegisterLogQueryServiceServer(grpcServer, &logQueryServer{});

	// Start the gRPC server
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve listener on localhost:8080: %v", err);
	} 
}