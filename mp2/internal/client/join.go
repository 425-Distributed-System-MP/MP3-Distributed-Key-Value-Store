package client

import (
	"context"
	"fmt"
	"time"

	"github.com/425-Distributed-System-MP/MP2-Distributed-Group-Membership/api/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// SendJoinRequest dials the introducer at introducerAddr and asks to join the
// group as self. Every machine except the introducer calls this on startup,
// since the introducer is the only well-known address a newcomer has.
func SendJoinRequest(introducerAddr string, self *pb.NodeID) (*pb.JoinResponse, error) {
	conn, err := grpc.NewClient(introducerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("failed to dial introducer at %q: %w", introducerAddr, err)
	}
	defer conn.Close()

	client := pb.NewMembershipServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.Join(ctx, &pb.JoinRequest{NodeId: self})
	if err != nil {
		return nil, fmt.Errorf("join request to introducer at %q failed: %w", introducerAddr, err)
	}

	return resp, nil
}
