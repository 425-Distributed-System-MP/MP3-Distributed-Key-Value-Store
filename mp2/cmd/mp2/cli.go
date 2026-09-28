package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"

	"MP2-Distributed-Group-Membership/mp1/querier"
	"MP2-Distributed-Group-Membership/mp2/api/pb"
	"MP2-Distributed-Group-Membership/mp2/internal/membership"
	"MP2-Distributed-Group-Membership/mp2/internal/server"
)

func startCLI(node *server.MembershipServer) {
	// Get command params from user
	queue := make(chan string, 1)
	defer close(queue)
	scanner := bufio.NewScanner(os.Stdin)
	for {
		err := getUserCommand(scanner, queue)
		if err == io.EOF {
			fmt.Println("Closing input stream")
			break
		}
		if err != nil {
			fmt.Printf("Received invalid parameters, please try again: %v", err)
			continue
		}

		query := <-queue

		if query == "" {
			continue
		}

		params := strings.SplitN(query, " ", 2)
		command := params[0] // some commands require arguments

		switch command {
		case "list_mem":
			listMembers(node)
		case "list_self":
			fmt.Println(membership.ToNodeKey(node.SelfID()))
		case "join":
			node.ReJoin()
		case "leave":
			node.InitiateLeave()
		case "grep":
			if len(params) < 2 || strings.TrimSpace(params[1]) == "" {
				fmt.Println("Usage: grep <pattern>")
				break
			}
			runGrep(node, scanner, params[1])
		case "display_suspects":
			displaySuspects(node)
		case "switch":
			if len(params) < 2 {
				fmt.Println("Usage: switch {suspect, nosuspect}")
				break
			}
			switchProtocol(node, params[1])
		case "display_protocol":
			displayProtocol(node)
		case "set_drop_rate":
			if len(params) < 2 || strings.TrimSpace(params[1]) == "" {
				fmt.Println("Usage: set_drop_rate <0-100>")
				break
			}
			set_drop_rate(node, params[1])
		default:
			fmt.Println("Not Implemented!")
		}
		fmt.Println()
	}
}

// set_drop_rate sets the group-wide receiver drop rate (percent, 0-100)
func set_drop_rate(node *server.MembershipServer, dropRate string) {
	dropRateF, err := strconv.ParseFloat(strings.TrimSpace(dropRate), 32)
	if err != nil || dropRateF < 0 || dropRateF > 100 {
		fmt.Printf("Failed to set drop rate %q: expected a number from 0 to 100\n", dropRate)
		return
	}
	node.SetDropRate(float32(dropRateF))
}

// displaySuspects prints every process this node ever suspected, with the
// time since launch at which it did.
func displaySuspects(node *server.MembershipServer) {
	suspects := node.SuspectHistory()
	if len(suspects) == 0 {
		fmt.Println("No processes suspected")
		return
	}
	for idx, r := range suspects {
		fmt.Printf("%d. %s suspected at +%.3fs\n", idx, r.Node, r.Since.Seconds())
	}
}

// switchProtocol turns suspicion on or off for the whole group.
func switchProtocol(node *server.MembershipServer, arg string) {
	switch strings.TrimSpace(arg) {
	case "suspect":
		node.SetSuspicion(true)
	case "nosuspect":
		node.SetSuspicion(false)
	default:
		fmt.Println("Usage: switch {suspect, nosuspect}")
		return
	}
	displayProtocol(node)
}

// displayProtocol prints whether suspicion is enabled.
func displayProtocol(node *server.MembershipServer) {
	if node.SuspicionEnabled() {
		fmt.Println("Gossip+S: suspicion enabled")
	} else {
		fmt.Println("Gossip: suspicion disabled")
	}
}

// listMembers prints the active members sorted by key, with status, heartbeat counter and incarnation.
func listMembers(node *server.MembershipServer) {
	members := node.AliveMembers()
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
func runGrep(node *server.MembershipServer, scanner *bufio.Scanner, pattern string) {
	fmt.Println("Enter the flags to include in the search (Press Enter to continue):")
	if !scanner.Scan() {
		return
	}
	flags := strings.Fields(scanner.Text())

	if err := querier.ValidateSearchParams(pattern, flags); err != nil {
		fmt.Printf("Received invalid parameters, please try again: %v\n", err)
		return
	}

	selfKey := membership.ToNodeKey(node.SelfID())
	var targets []querier.Target
	for _, m := range node.AliveMembers() {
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

func getUserCommand(scanner *bufio.Scanner, queue chan<- string) error {
	var (
		query string
	)
	fmt.Println("Enter command (Press Enter to continue, or type :q to quit):")
	if scanner.Scan() {
		query = scanner.Text()
	} else {
		return io.EOF
	}

	if query == ":q" {
		return io.EOF
	}

	queue <- query
	return nil
}
