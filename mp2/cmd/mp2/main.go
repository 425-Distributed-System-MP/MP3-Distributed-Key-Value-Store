package main

import (
	"context"
	"log"
	"net"
	"strconv"
	"time"

	"github.com/425-Distributed-System-MP/MP2-Distributed-Group-Membership/api/pb"
	"github.com/425-Distributed-System-MP/MP2-Distributed-Group-Membership/internal/client"
	"github.com/425-Distributed-System-MP/MP2-Distributed-Group-Membership/internal/config"
	"github.com/425-Distributed-System-MP/MP2-Distributed-Group-Membership/internal/server"

	"google.golang.org/grpc"
)

func main() {
	if err := config.LoadDotEnv(".env"); err != nil {
		log.Printf("failed to load .env file: %v", err)
	}

	machineID, err := config.LoadMachineIDFromEnv()
	if err != nil {
		log.Fatalf("failed to load machine ID: %v", err)
	}

	introducerID, err := config.LoadIntroducerIDFromEnv()
	if err != nil {
		log.Fatalf("failed to load introducer ID: %v", err)
	}

	machines, err := config.LoadMachines("configs/machines.json")
	if err != nil {
		log.Fatalf("failed to load machines config: %v", err)
	}

	self, ok := config.FindByID(machines, machineID)
	if !ok {
		log.Fatalf("machine ID %q (from MACHINE_ID) not found in configs/machines.json", machineID)
	}

	introducer, ok := config.FindByID(machines, introducerID)
	if !ok {
		log.Fatalf("introducer ID %q (from INTRODUCER_ID) not found in configs/machines.json", introducerID)
	}

	selfHost, selfPortStr, err := net.SplitHostPort(self.Address)
	if err != nil {
		log.Fatalf("failed to parse this machine's address %q: %v", self.Address, err)
	}
	selfPort, err := strconv.ParseUint(selfPortStr, 10, 32)
	if err != nil {
		log.Fatalf("failed to parse this machine's port %q: %v", selfPortStr, err)
	}

	isIntroducer := machineID == introducerID

	selfNodeID := &pb.NodeID{
		Ip:              selfHost,
		Port:            uint32(selfPort),
		JoinedTimestamp: uint64(time.Now().UnixMilli()),
	}

	membershipServer := server.NewMembershipServer(selfNodeID, isIntroducer)

	lis, err := net.Listen("tcp", ":"+selfPortStr)
	if err != nil {
		log.Fatalf("failed to listen on port %s: %v", selfPortStr, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterMembershipServiceServer(grpcServer, membershipServer)

	go func() {
		log.Printf("membership service for %s listening on %s", machineID, self.Address)
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("membership service stopped serving: %v", err)
		}
	}()

	if !isIntroducer {
		log.Printf("sending join request to introducer %s at %s", introducerID, introducer.Address)
		resp, err := client.SendJoinRequest(introducer.Address, selfNodeID)
		if err != nil {
			log.Fatalf("failed to join via introducer: %v", err)
		}
		membershipServer.AddMembersFromIntroducer(resp.GetMembers())
		log.Printf("joined group via introducer; received %d known members", len(resp.GetMembers()))
	}

	membershipServer.StartBackgroundLoops(context.Background())

	select {}
}
