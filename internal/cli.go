package mp3

import (
	"bufio"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"

	"MP3-Distributed-Key-Value-Store/internal/kv"
	"MP3-Distributed-Key-Value-Store/internal/replication"
	"MP3-Distributed-Key-Value-Store/internal/ring"
	"MP3-Distributed-Key-Value-Store/internal/store"
	"MP3-Distributed-Key-Value-Store/mp2/node"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Command handles one CLI command and may read further input from the scanner.
type Command func(args string, in *bufio.Scanner)

// RunCLI reads commands until ":q" or end of input. The node keeps running after
// it returns.
func RunCLI(cmds map[string]Command) {
	runCLI(os.Stdin, os.Stdout, cmds)
}

func runCLI(in io.Reader, out io.Writer, cmds map[string]Command) {
	scanner := bufio.NewScanner(in)
	for {
		fmt.Fprintln(out, "Enter command (Press Enter to continue, or type :q to quit):")
		if !scanner.Scan() || scanner.Text() == ":q" {
			fmt.Fprintln(out, "Closing input stream")
			return
		}

		query := scanner.Text()
		if query == "" {
			continue
		}

		name, args, _ := strings.Cut(query, " ")
		// Accept the demo's multiput(key, VM,...) spelling as well.
		if strings.HasPrefix(name, "multiput(") {
			name, args = "multiput", strings.TrimPrefix(query, "multiput")
		}
		if cmd, ok := cmds[name]; ok {
			cmd(args, scanner)
		} else {
			fmt.Fprintln(out, "Not Implemented!")
		}
		fmt.Fprintln(out)
	}
}

func (r *Runtime) Commands() map[string]Command {
	membership := r.Membership.Commands()
	return map[string]Command{
		"put":              r.putCommand,
		"get":              r.getCommand,
		"ls":               r.lsCommand,
		"liststore":        r.listStoreCommand,
		"getfromreplica":   r.getReplicaCommand,
		"list_mem_ids":     r.listMemberIDsCommand,
		"multiput":         r.multiputCommand,
		"consistency_mode": r.modeCommand,
		"mode":             r.modeCommand,

		// Reuse selected MP2/MP1 handlers; the fixed MP3 ring has no join/leave.
		"list_mem":         Command(membership["list_mem"]),
		"list_self":        Command(membership["list_self"]),
		"grep":             Command(membership["grep"]),
		"display_suspects": Command(membership["display_suspects"]),
		"switch":           Command(membership["switch"]),
		"display_protocol": Command(membership["display_protocol"]),
		"set_drop_rate":    Command(membership["set_drop_rate"]),
	}
}

func (r *Runtime) putCommand(args string, _ *bufio.Scanner) {
	a := strings.Fields(args)
	if len(a) != 2 {
		fmt.Println("Usage: put key localfilename")
		return
	}
	f, err := os.Open(a[1])
	if err != nil {
		fmt.Println("put ERROR:", err)
		return
	}
	value, err := io.ReadAll(io.LimitReader(f, store.MaxValueSize+1))
	f.Close()
	if err != nil {
		fmt.Println("put ERROR:", err)
		return
	}
	result, err := r.Coordinator.Put(context.Background(), a[0], value)
	if err != nil {
		fmt.Printf("put %s: %v\n", outcome(err), err)
		return
	}
	printPut(a[0], result)
}

func printPut(key string, result replication.Result) {
	fmt.Println(putLine(key, result))
}

func putLine(key string, result replication.Result) string {
	return fmt.Sprintf("put %s completed %s keyID=%s version=%s durable acknowledgers=%s", key, kv.OK, result.KeyID, result.Record.Version, strings.Join(result.Acknowledgers, ","))
}

func (r *Runtime) getCommand(args string, _ *bufio.Scanner) {
	a := strings.Fields(args)
	if len(a) != 2 {
		fmt.Println("Usage: get key localfilename")
		return
	}
	result, err := r.Coordinator.Get(context.Background(), a[0])
	writeGet("get", a[1], result.Record, err)
}

func writeGet(command, path string, record store.Record, err error) {
	if err != nil {
		fmt.Printf("%s %s: %v\n", command, outcome(err), err)
		return
	}
	if !record.Found {
		fmt.Printf("%s completed %s version=%s\n", command, kv.NotFound, record.Version)
		return
	}
	if err := os.WriteFile(path, record.Value, 0o644); err != nil {
		fmt.Printf("%s ERROR writing output: %v\n", command, err)
		return
	}
	fmt.Printf("%s completed %s version=%s bytes=%d\n", command, kv.OK, record.Version, len(record.Value))
}

func (r *Runtime) resolveNode(text string) (string, error) {
	for _, n := range r.Ring.Nodes() {
		if n.Addr == text {
			return n.Addr, nil
		}
	}
	for _, m := range r.machines {
		if m.Host == text || m.ID == text {
			for _, n := range r.Ring.Nodes() {
				if strings.HasPrefix(n.Addr, m.Host+":") {
					return n.Addr, nil
				}
			}
		}
	}
	return "", fmt.Errorf("unknown VM %q (use a configured hostname, machine ID, or host:port)", text)
}

func (r *Runtime) getReplicaCommand(args string, _ *bufio.Scanner) {
	a := strings.Fields(args)
	if len(a) != 3 {
		fmt.Println("Usage: getfromreplica VMaddress key localfilename")
		return
	}
	addr, err := r.resolveNode(a[0])
	if err != nil {
		fmt.Println("getfromreplica ERROR:", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), r.Coordinator.opts.Timeout)
	defer cancel()
	response, err := r.Transport.Query(ctx, addr, a[1], r.Ring.Digest())
	writeGet("getfromreplica", a[2], response.Record, err)
}

func (r *Runtime) lsCommand(args string, _ *bufio.Scanner) {
	key := strings.TrimSpace(args)
	if key == "" {
		fmt.Println("Usage: ls key")
		return
	}
	fmt.Printf("keyID=%s\n", ring.Hash(key))
	for _, n := range r.Ring.Replicas(key) {
		fmt.Printf("%s nodeID=%s\n", n.Addr, n.ID)
	}
	fmt.Println("ls completed")
}

func (r *Runtime) listStoreCommand(string, *bufio.Scanner) {
	fmt.Printf("node=%s nodeID=%s\n", r.Self, ring.Hash(r.Self))
	for _, key := range r.Disk.Keys() {
		fmt.Printf("%s keyID=%s\n", key, ring.Hash(key))
	}
	fmt.Println("liststore completed")
}

func (r *Runtime) listMemberIDsCommand(string, *bufio.Scanner) {
	members := r.Membership.Members()
	slices.SortFunc(members, func(a, b node.Member) int { return strings.Compare(ring.Hash(a.Addr), ring.Hash(b.Addr)) })
	for _, m := range members {
		fmt.Printf("%s nodeID=%s up=%t\n", m.Addr, ring.Hash(m.Addr), m.Up)
	}
	fmt.Println("list_mem_ids completed")
}

func (r *Runtime) multiputCommand(args string, _ *bufio.Scanner) {
	a := strings.FieldsFunc(args, func(ch rune) bool { return ch == ',' || ch == '(' || ch == ')' || ch == ' ' || ch == '\t' })
	if len(a) < 2 {
		fmt.Println("Usage: multiput key VMaddress,...,VMaddress")
		return
	}
	var addresses []string
	for _, text := range a[1:] {
		addr, err := r.resolveNode(text)
		if err != nil {
			fmt.Println("multiput ERROR:", err)
			return
		}
		if slices.Contains(addresses, addr) {
			fmt.Println("multiput ERROR: duplicate VM", addr)
			return
		}
		addresses = append(addresses, addr)
	}
	ctx, cancel := context.WithTimeout(context.Background(), r.Coordinator.opts.Timeout)
	defer cancel()
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, addr := range addresses {
		wg.Go(func() {
			<-start
			result, err := r.Transport.DemoPut(ctx, addr, a[0])
			if err != nil {
				fmt.Printf("multiput VM=%s %s: %v\n", addr, outcome(err), err)
				return
			}
			// The value is random, so print its hash to compare with a fetched copy.
			fmt.Printf("multiput VM=%s %s sha256=%x\n", addr, putLine(a[0], result), sha256.Sum256(result.Record.Value))
		})
	}
	close(start)
	wg.Wait()
	fmt.Println("multiput completed")
}

func (r *Runtime) modeCommand(args string, _ *bufio.Scanner) {
	// Names are case-insensitive.
	mode, ok := node.ParseMode(strings.ToLower(strings.TrimSpace(args)))
	if !ok {
		fmt.Println("Usage: consistency_mode [strong|eventual-noRR|eventual-RR]")
		return
	}
	r.Membership.SetMode(mode)
	current, known := r.Membership.Mode()
	if !known {
		fmt.Println("consistency_mode ERROR: membership has not learned the mode yet")
		return
	}
	if current != node.Strong {
		fmt.Printf("consistency_mode completed %s (N=%d, R=%d, W=%d)\n", current, r.Ring.ReplicationFactor(), r.Coordinator.opts.ReadQuorum, r.Coordinator.opts.WriteQuorum)
		return
	}
	fmt.Printf("consistency_mode completed strong (N=%d, quorum=%d)\n", r.Ring.ReplicationFactor(), r.Ring.Quorum())
}

// outcome is the status of a put or get that failed with err.
func outcome(err error) kv.Status {
	if status.Code(err) == codes.DeadlineExceeded {
		return kv.Timeout
	}
	return kv.Error
}
