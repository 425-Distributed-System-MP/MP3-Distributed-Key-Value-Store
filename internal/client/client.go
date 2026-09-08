package main

import (
	"Distributed-Log-Querier/internal/pb"
	"context"
	"log"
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

func main() {
	configPath := "configs/machines.json"

	if err := loadDotEnv(".env"); err != nil {
		log.Printf("failed to load .env file: %v", err)
	}

	machines, err := loadMachines(configPath)
	if err != nil {
		log.Printf("failed to load machines config: %v", err)
	}

	selfID, err := loadMachineIDFromEnv()
	if err != nil {
		log.Printf("failed to load self config: %v", err)
	}

	// sleep 30 seconds to allow all machines to start up
	log.Printf("Sleeping for 30 seconds to allow all machines to start up...")
	time.Sleep(30 * time.Second)
	log.Printf("Starting membership check...")

	// create connections to all machines
	conns := dialAll(machines)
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

	for {
		alive := checkMembership(ctx, conns, machines, selfID)
		log.Printf("Alive machines: %v\n", alive)

		<-ticker.C
	}
}
