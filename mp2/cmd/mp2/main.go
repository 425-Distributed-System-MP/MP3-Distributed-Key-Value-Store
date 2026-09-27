package main

import (
	"context"
	"net"
	"os"
	"strconv"

	"MP2-Distributed-Group-Membership/config"
	"MP2-Distributed-Group-Membership/mp1/querier"
	"MP2-Distributed-Group-Membership/mp2/api/pb"
	"MP2-Distributed-Group-Membership/mp2/internal/logging"
	"MP2-Distributed-Group-Membership/mp2/internal/server"

	"google.golang.org/grpc"
)

func main() {
	if err := config.LoadDotEnv(".env"); err != nil {
		logging.LogSystem(logging.Error, "failed to load .env file: %v", err)
	}

	if logsFile, err := config.LoadLogsFileFromEnv(); err != nil {
		logging.LogSystem(logging.Error, "%v; logging to the terminal only", err)
	} else if err := logging.Setup(logsFile); err != nil {
		logging.LogSystem(logging.Error, "%v; logging to the terminal only", err)
	}

	machines, err := config.LoadMachines("config/machines.json")
	if err != nil {
		logging.Fatal("failed to load machines config: %v", err)
	}

	self, err := config.Self(machines)
	if err != nil {
		logging.Fatal("failed to find this machine: %v", err)
	}

	introducer, err := config.Introducer(machines)
	if err != nil {
		logging.Fatal("failed to find the introducer: %v", err)
	}

	introducerPort, err := config.LoadIntroducerPortFromEnv()
	if err != nil {
		logging.Fatal("failed to load introducer port: %v", err)
	}

	// The port comes from MACHINE_PORT in .env; a command-line argument overrides it.
	selfPortStr := ""
	if len(os.Args) > 1 {
		selfPortStr = os.Args[1]
	} else if selfPortStr, err = config.LoadMachinePortFromEnv(); err != nil {
		logging.Fatal("failed to load this machine's port: %v", err)
	}
	selfHost := self.Host

	selfPort, err := strconv.ParseUint(selfPortStr, 10, 32)
	if err != nil {
		logging.Fatal("failed to parse this machine's port %q: %v", selfPortStr, err)
	}
	isIntroducer := self.IsIntroducer()
	introducerAddr := net.JoinHostPort(introducer.Host, introducerPort)
	membershipServer := server.NewMembershipServer(selfHost, uint32(selfPort), isIntroducer, introducerAddr)

	lis, err := net.Listen("tcp", ":"+selfPortStr)
	if err != nil {
		logging.Fatal("failed to listen on port %s: %v", selfPortStr, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterMembershipServiceServer(grpcServer, membershipServer)

	go func() {
		logging.LogSystem(logging.Info, "membership service for %s listening on %s:%s", self.ID, selfHost, selfPortStr)
		if err := grpcServer.Serve(lis); err != nil {
			logging.Fatal("membership service stopped serving: %v", err)
		}
	}()

	// MP1's log query service, on its own fixed port.
	go querier.RunServer()

	// A failed join is logged inside JoinGroup; the node stays up unjoined (D24).
	_ = membershipServer.JoinGroup()

	membershipServer.StartBackgroundLoops(context.Background())

	// The CLI ends on :q or end of input; the node keeps running until killed (D30).
	go startCLI(membershipServer)

	select {}
}
