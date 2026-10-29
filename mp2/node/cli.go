package node

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"

	"MP3-Distributed-Key-Value-Store/mp1/querier"
	"MP3-Distributed-Key-Value-Store/mp2/api/pb"
	"MP3-Distributed-Key-Value-Store/mp2/internal/membership"
)

// Command handles one CLI command. args is the rest of the line after the
// command name; in is the CLI's input, for commands that prompt for more.
type Command func(args string, in *bufio.Scanner)

// RunCLI reads commands from stdin until ":q" or end of input and runs the
// matching handler. The node keeps running after it returns.
func RunCLI(cmds map[string]Command) {
	scanner := bufio.NewScanner(os.Stdin)
	for {
		fmt.Println("Enter command (Press Enter to continue, or type :q to quit):")
		if !scanner.Scan() || scanner.Text() == ":q" {
			fmt.Println("Closing input stream")
			return
		}

		query := scanner.Text()
		if query == "" {
			continue
		}

		name, args, _ := strings.Cut(query, " ")
		if cmd, ok := cmds[name]; ok {
			cmd(args, scanner)
		} else {
			fmt.Println("Not Implemented!")
		}
		fmt.Println()
	}
}

// Commands returns MP2's CLI commands.
func (n *Node) Commands() map[string]Command {
	return map[string]Command{
		"list_mem":         func(string, *bufio.Scanner) { n.listMembers() },
		"list_self":        func(string, *bufio.Scanner) { fmt.Println(membership.ToNodeKey(n.srv.SelfID())) },
		"join":             func(string, *bufio.Scanner) { n.srv.ReJoin() },
		"leave":            func(string, *bufio.Scanner) { n.srv.InitiateLeave() },
		"grep":             n.runGrep,
		"display_suspects": func(string, *bufio.Scanner) { n.displaySuspects() },
		"switch":           func(args string, _ *bufio.Scanner) { n.switchProtocol(args) },
		"display_protocol": func(string, *bufio.Scanner) { n.displayProtocol() },
		"set_drop_rate":    func(args string, _ *bufio.Scanner) { n.setDropRate(args) },
		"mode":             n.modeCommand,
	}
}

// setDropRate sets the group-wide receiver drop rate (percent, 0-100)
func (n *Node) setDropRate(dropRate string) {
	if strings.TrimSpace(dropRate) == "" {
		fmt.Println("Usage: set_drop_rate <0-100>")
		return
	}
	dropRateF, err := strconv.ParseFloat(strings.TrimSpace(dropRate), 32)
	if err != nil || dropRateF < 0 || dropRateF > 100 {
		fmt.Printf("Failed to set drop rate %q: expected a number from 0 to 100\n", dropRate)
		return
	}
	n.srv.SetDropRate(float32(dropRateF))
}

// displaySuspects prints every process this node ever suspected, with the
// time since launch at which it did.
func (n *Node) displaySuspects() {
	suspects := n.srv.SuspectHistory()
	if len(suspects) == 0 {
		fmt.Println("No processes suspected")
		return
	}
	for idx, r := range suspects {
		fmt.Printf("%d. %s suspected at +%.3fs\n", idx, r.Node, r.Since.Seconds())
	}
}

// switchProtocol turns suspicion on or off for the whole group.
func (n *Node) switchProtocol(arg string) {
	switch strings.TrimSpace(arg) {
	case "suspect":
		n.srv.SetSuspicion(true)
	case "nosuspect":
		n.srv.SetSuspicion(false)
	default:
		fmt.Println("Usage: switch {suspect, nosuspect}")
		return
	}
	n.displayProtocol()
}

// displayProtocol prints whether suspicion is enabled.
func (n *Node) displayProtocol() {
	if n.srv.SuspicionEnabled() {
		fmt.Println("Gossip+S: suspicion enabled")
	} else {
		fmt.Println("Gossip: suspicion disabled")
	}
}

// listMembers prints every member sorted by key, down ones included, with
// status, heartbeat counter and incarnation.
func (n *Node) listMembers() {
	members := n.srv.Members()
	slices.SortFunc(members, func(a, b *pb.MemberEntry) int {
		return strings.Compare(string(membership.ToNodeKey(a.GetNodeId())), string(membership.ToNodeKey(b.GetNodeId())))
	})
	for idx, m := range members {
		status := strings.TrimPrefix(m.GetStatus().String(), "MEMBER_STATUS_")
		fmt.Printf("%d. %s %s hb=%d inc=%d\n", idx, membership.ToNodeKey(m.GetNodeId()), status, m.GetHeartbeatCounter(), m.GetIncarnation())
	}
}

// runGrep prompts for flags, then queries this node's log and every other
// active member's log through MP1's querier.
func (n *Node) runGrep(pattern string, scanner *bufio.Scanner) {
	if strings.TrimSpace(pattern) == "" {
		fmt.Println("Usage: grep <pattern>")
		return
	}
	fmt.Println("Enter the flags to include in the search (Press Enter to continue):")
	if !scanner.Scan() {
		return
	}
	flags := strings.Fields(scanner.Text())

	if err := querier.ValidateSearchParams(pattern, flags); err != nil {
		fmt.Printf("Received invalid parameters, please try again: %v\n", err)
		return
	}

	selfKey := membership.ToNodeKey(n.srv.SelfID())
	var targets []querier.Target
	for _, m := range n.srv.AliveMembers() {
		key := membership.ToNodeKey(m.GetNodeId())
		if key == selfKey {
			continue
		}
		targets = append(targets, querier.Target{
			Key:  string(key),
			Addr: net.JoinHostPort(m.GetNodeId().GetIp(), querier.Port),
		})
	}

	results := querier.Query(context.Background(), string(selfKey), targets, pattern, flags)
	if results == nil {
		return
	}
	querier.PrintResults(results)
}
