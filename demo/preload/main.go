// Preload initializes benchmark keys through the running KV service and verifies
// every fixed replica before declaring the dataset ready for measurement.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"MP3-Distributed-Key-Value-Store/api/pb"
	"MP3-Distributed-Key-Value-Store/config"
	"MP3-Distributed-Key-Value-Store/internal/ring"
	"MP3-Distributed-Key-Value-Store/internal/store"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type settings struct {
	Count         int           `json:"requested_keys"`
	Size          int           `json:"value_bytes"`
	Prefix        string        `json:"prefix"`
	Seed          uint64        `json:"seed"`
	Workers       int           `json:"workers"`
	PutRetries    int           `json:"put_retries"`
	Resume        bool          `json:"resume"`
	Machines      string        `json:"machines_file"`
	Port          string        `json:"port"`
	Timeout       time.Duration `json:"-"`
	VerifyTimeout time.Duration `json:"-"`
	Manifest      string        `json:"-"`
}

type manifest struct {
	Settings      settings `json:"settings"`
	Started       string   `json:"started_utc"`
	Finished      string   `json:"finished_utc"`
	Complete      bool     `json:"complete"`
	Verified      int64    `json:"verified_keys"`
	Copies        int64    `json:"verified_replica_copies"`
	Addresses     []string `json:"coordinators"`
	RingDigest    string   `json:"ring_digest"`
	KeyFormat     string   `json:"key_format"`
	ValueFormat   string   `json:"value_format"`
	Timeout       string   `json:"rpc_timeout"`
	VerifyTimeout string   `json:"per_key_verification_timeout"`
	Error         string   `json:"error,omitempty"`
}

func keyName(prefix string, index int) string {
	return fmt.Sprintf("%s-%06d", prefix, index)
}

// The first 16 bytes encode index and seed. Different indexes therefore produce
// distinct values, with SHA-256 expansion making the remaining bytes repeatable.
func valueFor(seed uint64, index, size int) []byte {
	value := make([]byte, size)
	binary.BigEndian.PutUint64(value[:8], uint64(index))
	binary.BigEndian.PutUint64(value[8:16], seed)
	var input [24]byte
	copy(input[:16], value[:16])
	for offset, block := 16, uint64(0); offset < size; block++ {
		binary.BigEndian.PutUint64(input[16:], block)
		digest := sha256.Sum256(input[:])
		offset += copy(value[offset:], digest[:])
	}
	return value
}

func recordOf(record *pb.Record) (store.Record, error) {
	if record == nil {
		return store.Record{}, errors.New("missing record in RPC response")
	}
	r := store.Record{Found: record.GetFound(), Value: record.GetValue(), Version: store.Version{
		Counter: record.GetVersion().GetCounter(), Writer: record.GetVersion().GetWriter(),
	}}
	return r, r.Validate()
}

func retryable(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	default:
		return false
	}
}

func pause(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// A timed-out Put may still propagate. A later tag with the identical preload
// value is safe to write back, but all replicas must converge to that tag.
type higherVersion struct{ record *pb.Record }

func (e *higherVersion) Error() string { return "higher version with matching preload data" }

func queryReplica(ctx context.Context, client pb.KVClient, address, key, digest string, timeout time.Duration) (*pb.Record, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, timeout)
		reply, err := client.Query(rpcCtx, &pb.QueryRequest{Key: key, RingDigest: digest})
		cancel()
		if err == nil {
			if reply.GetNodeId() != address {
				return nil, fmt.Errorf("replica identity mismatch: got %q, want %q", reply.GetNodeId(), address)
			}
			_, err = recordOf(reply.GetRecord())
			return reply.GetRecord(), err
		}
		if !retryable(err) {
			return nil, err
		}
		if err := pause(ctx, 100*time.Millisecond); err != nil {
			return nil, err
		}
	}
}

func verifyReplica(ctx context.Context, client pb.KVClient, address, key, digest string, expected *pb.Record, timeout time.Duration) error {
	want, err := recordOf(expected)
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		record, err := queryReplica(ctx, client, address, key, digest, timeout)
		if err == nil {
			current, validationErr := recordOf(record)
			if validationErr != nil {
				return validationErr
			}
			cmp := current.Version.Compare(want.Version)
			if cmp > 0 {
				if current.Found == want.Found && bytes.Equal(current.Value, want.Value) {
					return &higherVersion{record: record}
				}
				return fmt.Errorf("concurrent write: replica has %s, preload wrote %s", current.Version, want.Version)
			}
			if cmp == 0 {
				if current.Found != want.Found || !bytes.Equal(current.Value, want.Value) {
					return errors.New("same version has different preload data")
				}
				return nil
			}
			// Complete propagation of the already-coordinated write if a replica
			// missed the server's background update. Never create a new tag here.
			rpcCtx, cancel := context.WithTimeout(ctx, timeout)
			ack, updateErr := client.Update(rpcCtx, &pb.UpdateRequest{Key: key, RingDigest: digest, Record: expected})
			cancel()
			err = updateErr
			if err == nil && ack.GetNodeId() != address {
				return errors.New("update replica identity mismatch")
			}
			if err == nil {
				continue // Query again to verify both the tag and stored bytes.
			}
		}
		if !retryable(err) {
			return err
		}
		if err := pause(ctx, 100*time.Millisecond); err != nil {
			return err
		}
	}
}

func preloadKey(ctx context.Context, cfg settings, clients map[string]pb.KVClient, r *ring.Ring, coordinator string, index int) error {
	key := keyName(cfg.Prefix, index)
	value := valueFor(cfg.Seed, index, cfg.Size)
	rpcCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	response, err := clients[coordinator].Put(rpcCtx, &pb.OperationRequest{Key: key, Value: value})
	cancel()
	if err != nil {
		return fmt.Errorf("put %q through %s: %w", key, coordinator, err)
	}
	written, err := recordOf(response.GetRecord())
	if err != nil {
		return fmt.Errorf("put %q returned invalid data: %w", key, err)
	}
	if !written.Found || !bytes.Equal(written.Value, value) || response.GetKeyId() != ring.Hash(key) {
		return fmt.Errorf("put %q returned unexpected data or key ID", key)
	}
	verifyCtx, stop := context.WithTimeout(ctx, cfg.VerifyTimeout)
	defer stop()
	errors := make(chan error, r.ReplicationFactor())
	var pending sync.WaitGroup
	for _, replica := range r.Replicas(key) {
		pending.Go(func() {
			err := verifyReplica(verifyCtx, clients[replica.Addr], replica.Addr, key, r.Digest(), response.GetRecord(), cfg.Timeout)
			if err != nil {
				errors <- fmt.Errorf("verify %q at %s: %w", key, replica.Addr, err)
				stop()
			}
		})
	}
	pending.Wait()
	close(errors)
	for err := range errors {
		return err
	}
	return nil
}

func preload(ctx context.Context, cfg settings, clients map[string]pb.KVClient, r *ring.Ring, addresses []string, progress io.Writer) (int64, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var next, verified atomic.Int64
	var workers sync.WaitGroup
	errors := make(chan error, 1)
	started := time.Now()
	for worker := 0; worker < min(cfg.Workers, cfg.Count); worker++ {
		workers.Go(func() {
			coordinator := addresses[worker%len(addresses)]
			for ctx.Err() == nil {
				index := int(next.Add(1) - 1)
				if index >= cfg.Count {
					return
				}
				if err := preloadKey(ctx, cfg, clients, r, coordinator, index); err != nil {
					select {
					case errors <- err:
					default:
					}
					cancel()
					return
				}
				count := verified.Add(1)
				if count%1000 == 0 || count == int64(cfg.Count) {
					fmt.Fprintf(progress, "Verified %d/%d keys on all %d replicas (%.1fs)\n", count, cfg.Count, r.ReplicationFactor(), time.Since(started).Seconds())
				}
			}
		})
	}
	workers.Wait()
	select {
	case err := <-errors:
		return verified.Load(), err
	default:
		return verified.Load(), ctx.Err()
	}
}

func connect(ctx context.Context, addresses []string, timeout time.Duration) (map[string]pb.KVClient, func(), error) {
	clients := make(map[string]pb.KVClient)
	var connections []*grpc.ClientConn
	closeAll := func() {
		for _, connection := range connections {
			connection.Close()
		}
	}
	for _, address := range addresses {
		connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			closeAll()
			return nil, func() {}, err
		}
		connections = append(connections, connection)
		clients[address] = pb.NewKVClient(connection)
		connection.Connect()
	}
	readyCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for i, connection := range connections {
		for {
			state := connection.GetState()
			if state == connectivity.Ready {
				break
			}
			if !connection.WaitForStateChange(readyCtx, state) {
				closeAll()
				return nil, func() {}, fmt.Errorf("cluster not ready at %s: %w", addresses[i], readyCtx.Err())
			}
		}
	}
	return clients, closeAll, nil
}

func writeManifest(path string, result manifest) error {
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".preload-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := file.Write(append(data, '\n'))
	closeErr := file.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

func run() error {
	var cfg settings
	flag.IntVar(&cfg.Count, "count", 100000, "number of keys to preload")
	flag.IntVar(&cfg.Size, "value-size", 1024, "bytes per value (16 through 1048576)")
	flag.StringVar(&cfg.Prefix, "prefix", "bench", "keys are PREFIX-000000 through PREFIX-(count-1)")
	flag.Uint64Var(&cfg.Seed, "seed", 425, "repeatable value-generation seed; reuse across compared variants")
	flag.IntVar(&cfg.Workers, "workers", 10, "concurrent clients, each issuing one put at a time")
	flag.StringVar(&cfg.Machines, "machines", "config/machines.json", "cluster membership manifest")
	flag.StringVar(&cfg.Port, "port", "8080", "common membership/KV port on all VMs")
	flag.DurationVar(&cfg.Timeout, "timeout", 10*time.Second, "timeout for each RPC and cluster readiness")
	flag.DurationVar(&cfg.VerifyTimeout, "verify-timeout", 30*time.Second, "maximum replica-verification time per key")
	flag.StringVar(&cfg.Manifest, "manifest", filepath.Join("demo", "test-results", "preload-"+time.Now().UTC().Format("20060102T150405.000000000Z")+".json"), "write settings, verification counts, and completion status here")
	flag.Parse()
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", flag.Args())
	}
	if cfg.Count <= 0 || cfg.Workers <= 0 || cfg.Size < 16 || cfg.Size > store.MaxValueSize || cfg.Timeout <= 0 || cfg.VerifyTimeout <= 0 {
		return errors.New("count, workers, and timeouts must be positive; value-size must be between 16 and 1048576")
	}
	if cfg.Prefix == "" || strings.ContainsAny(cfg.Prefix, " \t\r\n") {
		return errors.New("prefix must be nonempty without whitespace")
	}
	if port, err := strconv.ParseUint(cfg.Port, 10, 16); err != nil || port == 0 {
		return fmt.Errorf("invalid port %q", cfg.Port)
	}
	machines, err := config.LoadMachines(cfg.Machines)
	if err != nil {
		return err
	}
	if len(machines) != 10 {
		return fmt.Errorf("benchmark preload requires 10 configured VMs, got %d", len(machines))
	}
	addresses := make([]string, len(machines))
	for i, machine := range machines {
		addresses[i] = net.JoinHostPort(machine.Host, cfg.Port)
	}
	r, err := ring.New(addresses, 5)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	result := manifest{Settings: cfg, Started: time.Now().UTC().Format(time.RFC3339Nano), Addresses: addresses,
		RingDigest: r.Digest(), KeyFormat: cfg.Prefix + "-%06d", ValueFormat: "preload-v1: big-endian index/seed + SHA-256 expansion",
		Timeout: cfg.Timeout.String(), VerifyTimeout: cfg.VerifyTimeout.String()}
	fmt.Printf("Preloading %d keys, %d bytes each, seed=%d, workers=%d, nodes=%d\n", cfg.Count, cfg.Size, cfg.Seed, cfg.Workers, len(addresses))
	clients, closeAll, loadErr := connect(ctx, addresses, cfg.Timeout)
	if loadErr == nil {
		defer closeAll()
		result.Verified, loadErr = preload(ctx, cfg, clients, r, addresses, os.Stdout)
	}
	result.Finished = time.Now().UTC().Format(time.RFC3339Nano)
	result.Copies = result.Verified * int64(r.ReplicationFactor())
	result.Complete = loadErr == nil && result.Verified == int64(cfg.Count)
	if loadErr != nil {
		result.Error = loadErr.Error()
	}
	if err := writeManifest(cfg.Manifest, result); err != nil {
		return errors.Join(loadErr, fmt.Errorf("write manifest: %w", err))
	}
	fmt.Printf("Manifest: %s\n", cfg.Manifest)
	if !result.Complete {
		return fmt.Errorf("preload incomplete: verified %d/%d keys: %w", result.Verified, cfg.Count, loadErr)
	}
	fmt.Printf("PRELOAD COMPLETE: %d keys, %d verified replica copies. Ready for measurement.\n", result.Verified, result.Copies)
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
