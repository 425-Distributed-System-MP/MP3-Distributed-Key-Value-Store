package node

import (
	"bufio"
	"fmt"
	"strings"

	"MP3-Distributed-Key-Value-Store/mp2/api/pb"
)

// Mode is the group-wide consistency mode. Strong is the default.
type Mode int

const (
	Strong Mode = iota
	Eventual
)

func (m Mode) String() string {
	if m == Eventual {
		return "eventual"
	}
	return "strong"
}

func toMode(l pb.ConsistencyLevel) Mode {
	if l == pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL {
		return Eventual
	}
	return Strong
}

func toLevel(m Mode) pb.ConsistencyLevel {
	if m == Eventual {
		return pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL
	}
	return pb.ConsistencyLevel_CONSISTENCY_LEVEL_STRONG
}

// SetMode switches the whole group to m; gossip and join carry it to every node.
func (n *Node) SetMode(m Mode) {
	n.srv.SetConsistencyLevel(toLevel(m))
}

// Mode returns the consistency mode this node currently knows of, and false if
// it has not learned it yet (a node learns it when it joins).
func (n *Node) Mode() (Mode, bool) {
	level := n.srv.ConsistencyLevel()
	return toMode(level), level != pb.ConsistencyLevel_CONSISTENCY_LEVEL_UNSPECIFIED
}

// OnModeChange registers fn to run when this node's mode changes, whether from
// SetMode or from gossip. It does not run on a node that was down during the
// switch, so after Start compare Mode() with the mode your data was written in.
func (n *Node) OnModeChange(fn func(old, new Mode)) {
	n.srv.OnConsistencyChange(func(old, new pb.ConsistencyLevel) { fn(toMode(old), toMode(new)) })
}

// modeCommand is a temporary command for testing the group-wide mode.
func (n *Node) modeCommand(args string, _ *bufio.Scanner) {
	switch strings.TrimSpace(args) {
	case "":
	case "strong":
		n.SetMode(Strong)
	case "eventual":
		n.SetMode(Eventual)
	default:
		fmt.Println("Usage: mode [strong|eventual]")
		return
	}
	if mode, known := n.Mode(); known {
		fmt.Println("consistency mode:", mode)
	} else {
		fmt.Println("consistency mode: unknown")
	}
}
