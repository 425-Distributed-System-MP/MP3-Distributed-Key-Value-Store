package server

import (
	"slices"

	"MP2-Distributed-Group-Membership/mp2/internal/membership"
)

// nextPeersRoundRobin returns up to gossipFanout peers, continuing from where
// the previous call stopped and wrapping around at the end.
func (s *MembershipServer) nextPeersRoundRobin(alive []membership.NodeKey) []membership.NodeKey {
	if len(alive) == 0 {
		return nil
	}

	// sort the list to avoid starvation
	slices.Sort(alive)

	s.peerCursor %= len(alive)
	n := min(gossipFanout, len(alive))
	picked := make([]membership.NodeKey, n)
	for i := range picked {
		picked[i] = alive[(s.peerCursor+i)%len(alive)]
	}
	s.peerCursor = (s.peerCursor + n) % len(alive)
	return picked
}
