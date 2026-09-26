package client

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/425-Distributed-System-MP/MP2-Distributed-Group-Membership/api/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type peerConn struct {
	cc     *grpc.ClientConn
	client pb.MembershipServiceClient
}

var (
	connsMu sync.Mutex
	conns   = map[string]*peerConn{}
)

// getConn returns the cached connection to peerAddr, creating it on first use.
func getConn(peerAddr string) (*peerConn, error) {
	connsMu.Lock()
	defer connsMu.Unlock()

	if c, ok := conns[peerAddr]; ok {
		return c, nil
	}
	cc, err := grpc.NewClient(peerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("failed to dial peer at %q: %w", peerAddr, err)
	}
	c := &peerConn{cc: cc, client: pb.NewMembershipServiceClient(cc)}
	conns[peerAddr] = c
	return c, nil
}

// SendGossip pushes msg to peerAddr over a cached connection. Failures are
// routine (the peer may have failed); callers should log and move on.
func SendGossip(peerAddr string, msg *pb.GossipMessage) error {
	c, err := getConn(peerAddr)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if _, err := c.client.Gossip(ctx, msg); err != nil {
		return fmt.Errorf("gossip to %q failed: %w", peerAddr, err)
	}
	return nil
}

// Evict closes and drops the cached connection to peerAddr.
func Evict(peerAddr string) {
	connsMu.Lock()
	c, ok := conns[peerAddr]
	delete(conns, peerAddr)
	connsMu.Unlock()
	if ok {
		c.cc.Close()
	}
}

// CloseAll closes every cached connection.
func CloseAll() {
	connsMu.Lock()
	defer connsMu.Unlock()
	for addr, c := range conns {
		c.cc.Close()
		delete(conns, addr)
	}
}
