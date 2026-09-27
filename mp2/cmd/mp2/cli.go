package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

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
		default:
			fmt.Println("Not Implemented!")
		}
		fmt.Println()
	}
}

// listMembers prints the active members sorted by key, with status and heartbeat counter.
func listMembers(node *server.MembershipServer) {
	members := node.AliveMembers()
	slices.SortFunc(members, func(a, b *pb.MemberEntry) int {
		return strings.Compare(string(membership.ToNodeKey(a.GetNodeId())), string(membership.ToNodeKey(b.GetNodeId())))
	})
	for idx, m := range members {
		status := strings.TrimPrefix(m.GetStatus().String(), "MEMBER_STATUS_")
		fmt.Printf("%d. %s %s hb=%d\n", idx, membership.ToNodeKey(m.GetNodeId()), status, m.GetHeartbeatCounter())
	}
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
