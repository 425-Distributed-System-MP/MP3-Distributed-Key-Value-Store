package querier

import (
	"MP2-Distributed-Group-Membership/mp1/internal/pb"
	"MP2-Distributed-Group-Membership/mp1/internal/search"
	"context"
	"log"
	"net"

	"github.com/google/uuid"
	"google.golang.org/grpc"
)

// Port is the fixed port every machine's log query service listens on.
const Port = "8081"

type logQueryServer struct {
	pb.UnimplementedLogQueryServiceServer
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

func RunServer() {
	// Create a new gRPC server
	grpcServer := grpc.NewServer()

	// Listen on a specific port
	lis, err := net.Listen("tcp", ":"+Port)
	if err != nil {
		log.Fatalf("Failed to listen on port %s: %v", Port, err)
	} else {
		log.Printf("Listening on port %s", Port)
	}

	// Register the log query service with the gRPC server
	pb.RegisterLogQueryServiceServer(grpcServer, &logQueryServer{})

	// Start the gRPC server
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve listener on localhost:%s: %v", Port, err)
	}
}
