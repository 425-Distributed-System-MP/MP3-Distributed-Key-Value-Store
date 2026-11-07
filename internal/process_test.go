package mp3

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"MP3-Distributed-Key-Value-Store/api/pb"
	"MP3-Distributed-Key-Value-Store/internal/ring"
	"MP3-Distributed-Key-Value-Store/internal/store"

	"google.golang.org/grpc"
)

type processConfig struct {
	Address, Directory string
	Addresses          []string
}

// The test binary doubles as an actual KV server subprocess. Its process is
// force-killed by the parent; no graceful flush or cleanup runs in the child.
func TestKVProcessHelper(t *testing.T) {
	encoded := os.Getenv("MP3_TEST_PROCESS_CONFIG")
	if encoded == "" {
		t.Skip("subprocess helper")
	}
	var cfg processConfig
	if err := json.Unmarshal([]byte(encoded), &cfg); err != nil {
		t.Fatal(err)
	}
	r, err := ring.New(cfg.Addresses)
	if err != nil {
		t.Fatal(err)
	}
	disk, err := store.Open(cfg.Directory, cfg.Address+"\n"+r.Digest())
	if err != nil {
		t.Fatal(err)
	}
	c, err := New(Options{Self: cfg.Address, Ring: r, Store: disk, Transport: &GRPCTransport{}, Timeout: 700 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	c.Register(server)
	fmt.Println("READY")
	if err := server.Serve(lis); err != nil {
		t.Fatal(err)
	}
}

type kvProcess struct {
	cmd    *exec.Cmd
	stderr *os.File
}

func startKVProcess(t *testing.T, cfg processConfig) *kvProcess {
	t.Helper()
	encoded, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestKVProcessHelper$")
	cmd.Env = append(os.Environ(), "MP3_TEST_PROCESS_CONFIG="+string(encoded))
	stderr, err := os.CreateTemp(t.TempDir(), "child-stderr-")
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		stderr.Close()
		t.Fatal(err)
	}
	p := &kvProcess{cmd: cmd, stderr: stderr}
	t.Cleanup(p.kill)
	ready := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		if scanner.Scan() {
			ready <- scanner.Text()
		} else {
			ready <- "EOF"
		}
	}()
	select {
	case line := <-ready:
		if line != "READY" {
			p.kill()
			data, _ := os.ReadFile(stderr.Name())
			t.Fatalf("child startup: %s %s", line, data)
		}
	case <-time.After(10 * time.Second):
		p.kill()
		t.Fatal("child startup timed out")
	}
	return p
}

func (p *kvProcess) kill() {
	if p.cmd != nil {
		p.cmd.Process.Kill() // SIGKILL on the supported Unix demo/test platforms
		p.cmd.Wait()
		p.cmd = nil
		p.stderr.Close()
	}
}

func TestGRPCQuorumsAndSIGKILLRecovery(t *testing.T) {
	var listeners []net.Listener
	var addresses []string
	for i := 0; i < 5; i++ {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for _, l := range listeners {
				l.Close()
			}
			t.Fatal(err)
		}
		listeners = append(listeners, lis)
		addresses = append(addresses, lis.Addr().String())
	}
	for _, lis := range listeners {
		lis.Close()
	}
	r, err := ring.New(addresses)
	if err != nil {
		t.Fatal(err)
	}
	configs := make([]processConfig, 5)
	processes := make([]*kvProcess, 5)
	for i := range processes {
		configs[i] = processConfig{Address: addresses[i], Addresses: addresses, Directory: filepath.Join(t.TempDir(), "disk")}
		processes[i] = startKVProcess(t, configs[i])
	}
	transport := &GRPCTransport{}
	defer transport.Close()
	client, err := transport.client(addresses[0])
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	value := bytes.Repeat([]byte{0, 255, 128, 3}, store.MaxValueSize/4)
	put, err := client.Put(ctx, &pb.OperationRequest{Key: "binary", Value: value})
	if err != nil {
		t.Fatal(err)
	}
	version := fromProto(put.GetRecord()).Version
	// Wait until asynchronous propagation completes on every fixed replica.
	for _, addr := range addresses {
		for {
			reply, err := transport.Query(ctx, addr, "binary", r.Digest())
			if err == nil && reply.Record.Version == version && bytes.Equal(reply.Record.Value, value) {
				break
			}
			if ctx.Err() != nil {
				t.Fatalf("pre-crash propagation: %s %v", addr, err)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	processes[0].kill()
	processes[1].kill()
	client, err = transport.client(addresses[4])
	if err != nil {
		t.Fatal(err)
	}
	get, err := client.Get(ctx, &pb.OperationRequest{Key: "binary"})
	if err != nil || !bytes.Equal(get.GetRecord().GetValue(), value) {
		t.Fatalf("two crashed replicas: %v", err)
	}
	processes[2].kill()
	if _, err := client.Get(ctx, &pb.OperationRequest{Key: "absent"}); err == nil {
		t.Fatal("minority returned successful NOT_FOUND")
	}
	for _, p := range processes {
		p.kill()
	}
	// Every process was SIGKILLed. Restart with exactly the same identities/disks.
	for i := range processes {
		processes[i] = startKVProcess(t, configs[i])
	}
	get, err = client.Get(ctx, &pb.OperationRequest{Key: "binary"})
	if err != nil || !get.GetRecord().GetFound() || !bytes.Equal(get.GetRecord().GetValue(), value) || fromProto(get.GetRecord()).Version != version {
		t.Fatalf("full-cluster crash recovery: %v", err)
	}
	writer, err := transport.client(addresses[0])
	if err != nil {
		t.Fatal(err)
	}
	put, err = writer.Put(ctx, &pb.OperationRequest{Key: "binary", Value: []byte{}})
	if err != nil || fromProto(put.GetRecord()).Version.Compare(version) <= 0 {
		t.Fatalf("post-restart version: %v", err)
	}
	get, err = client.Get(ctx, &pb.OperationRequest{Key: "binary"})
	if err != nil || !get.GetRecord().GetFound() || len(get.GetRecord().GetValue()) != 0 {
		t.Fatalf("empty bytes over gRPC: %v", err)
	}
}
