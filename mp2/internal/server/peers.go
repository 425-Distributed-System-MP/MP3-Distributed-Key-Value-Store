package server

import "sort"

// nextPeersRoundRobin returns up to gossipFanout peers, continuing from where
// the previous call stopped and wrapping around at the end.
func (s *MembershipServer) nextPeersRoundRobin(alive []string) []string {
	if len(alive) == 0 {
		return nil
	}

	// sort the list to avoid starvation
	sort.Strings(alive)

	s.peerCursor %= len(alive)
	n := min(gossipFanout, len(alive))
	picked := make([]string, n)
	for i := range picked {
		picked[i] = alive[(s.peerCursor+i)%len(alive)]
	}
	s.peerCursor = (s.peerCursor + n) % len(alive)
	return picked
}
