package node

import "MP3-Distributed-Key-Value-Store/mp2/api/pb"

// Mode is the group-wide consistency mode. Strong is the default.
type Mode int

const (
	Strong Mode = iota
	// EventualNoRR is eventual consistency without read repair.
	EventualNoRR
	// EventualRR is eventual consistency that repairs stale replicas after a get.
	EventualRR
)

func (m Mode) String() string {
	switch m {
	case EventualNoRR:
		return "eventual-norr"
	case EventualRR:
		return "eventual-rr"
	}
	return "strong"
}

// ParseMode is the inverse of Mode.String.
func ParseMode(name string) (Mode, bool) {
	for _, m := range []Mode{Strong, EventualNoRR, EventualRR} {
		if m.String() == name {
			return m, true
		}
	}
	return Strong, false
}

func toMode(l pb.ConsistencyLevel) Mode {
	switch l {
	case pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL_NORR:
		return EventualNoRR
	case pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL_RR:
		return EventualRR
	}
	return Strong
}

func toLevel(m Mode) pb.ConsistencyLevel {
	switch m {
	case EventualNoRR:
		return pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL_NORR
	case EventualRR:
		return pb.ConsistencyLevel_CONSISTENCY_LEVEL_EVENTUAL_RR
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

// ModeVersion is the version of the current mode; it grows with every switch.
func (n *Node) ModeVersion() uint64 {
	return n.srv.ConsistencyVersion()
}

// RestoreMode sets the mode and version a restarted node last applied, before
// Run. OnModeChange then runs only if the group's mode differs.
func (n *Node) RestoreMode(m Mode, version uint64) {
	n.srv.RestoreConsistency(toLevel(m), version)
}

// OnModeChange registers fn to run when this node's mode changes, whether from
// SetMode or from gossip. It does not run on a node that was down during the
// switch, so after Start compare Mode() with the mode your data was written in.
func (n *Node) OnModeChange(fn func(old, new Mode)) {
	n.srv.OnConsistencyChange(func(old, new pb.ConsistencyLevel) { fn(toMode(old), toMode(new)) })
}
