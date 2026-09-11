package main

import (
	"Distributed-Log-Querier/internal/config"
	"Distributed-Log-Querier/internal/pb"
	"Distributed-Log-Querier/internal/search"
	"context"
	"log"
	"net"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

	if srcMachineID == destMachineID {
		return &pb.HeartbeatResponse{}, status.Error(codes.InvalidArgument, "Source and destination machines cannot be the same")
	}

	return &pb.HeartbeatResponse{HeartbeatResponseMetadata: &pb.RequestMetadata{
		Id:              uuid.New().String(),
		SourceMachineId: destMachineID,
		DestMachineId:   srcMachineID,
	}}, nil
}

func (s *logQueryServer) GetSearch(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	log.Printf("Received search request: %+v", req)

	metadata := req.GetSearchRequestMetadata()
	params := req.GetParams()

	result, err := search.LocalSearch(params.Query, params.Flags)

	responseMetadata := &pb.RequestMetadata{
		Id:              uuid.New().String(),
		SourceMachineId: metadata.DestMachineId,
		DestMachineId:   metadata.SourceMachineId,
	}

	if err != nil {
		return &pb.SearchResponse{
			SearchResult:           &pb.SearchResult{},
			SearchResponseMetadata: responseMetadata,
		}, err
	}

	return &pb.SearchResponse{
		SearchResult: &pb.SearchResult{
			Filename:  result.Filename,
			LineCount: result.LineCount,
			Logs:      result.Logs,
		},
		SearchResponseMetadata: responseMetadata,
	}, nil
}

func main() {
	if err := config.LoadDotEnv(".env"); err != nil {
		log.Printf("Failed to load .env file: %v", err)
	}

	// Create a new gRPC server
	grpcServer := grpc.NewServer()

	// Listen on a specific port
	lis, err := net.Listen("tcp", ":8080")
	if err != nil {
		log.Fatalf("Failed to listen on port 8080: %v", err)
	} else {
		log.Println("Listening on port 8080")
	}

	// Register the log query service with the gRPC server
	pb.RegisterLogQueryServiceServer(grpcServer, &logQueryServer{})

	// Start the gRPC server
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve listener on localhost:8080: %v", err)
	}
}
