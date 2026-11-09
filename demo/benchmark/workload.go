package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/csv"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"MP3-Distributed-Key-Value-Store/api/pb"
	"MP3-Distributed-Key-Value-Store/internal/store"

	"google.golang.org/grpc/status"
)

type statistics struct {
	Attempts            int64            `json:"attempts"`
	Successful          int64            `json:"successful"`
	Gets                int64            `json:"get_attempts"`
	Puts                int64            `json:"put_attempts"`
	HotGets             int64            `json:"hot_get_attempts,omitempty"`
	HotPuts             int64            `json:"hot_put_attempts,omitempty"`
	ColdGets            int64            `json:"cold_get_attempts,omitempty"`
	ColdPuts            int64            `json:"cold_put_attempts,omitempty"`
	LatencyNS           int64            `json:"total_latency_ns"`
	SuccessfulLatencyNS int64            `json:"successful_latency_ns"`
	Errors              map[string]int64 `json:"errors_by_status"`
}

func (s statistics) Failed() int64 { return s.Attempts - s.Successful }

func (s *statistics) add(other statistics) {
	s.Attempts += other.Attempts
	s.Successful += other.Successful
	s.Gets += other.Gets
	s.Puts += other.Puts
	s.HotGets += other.HotGets
	s.HotPuts += other.HotPuts
	s.ColdGets += other.ColdGets
	s.ColdPuts += other.ColdPuts
	s.LatencyNS += other.LatencyNS
	s.SuccessfulLatencyNS += other.SuccessfulLatencyNS
	if s.Errors == nil {
		s.Errors = make(map[string]int64)
	}
	for code, count := range other.Errors {
		s.Errors[code] += count
	}
}

type clientResult struct {
	ID       string     `json:"id"`
	Started  time.Time  `json:"started_utc"`
	Finished time.Time  `json:"finished_utc"`
	Elapsed  float64    `json:"elapsed_seconds"`
	Complete bool       `json:"complete"`
	Stats    statistics `json:"statistics"`
	Error    string     `json:"error,omitempty"`
}

type summary struct {
	Settings                settings       `json:"settings"`
	Complete                bool           `json:"complete"`
	Started                 time.Time      `json:"started_utc"`
	Finished                time.Time      `json:"finished_utc"`
	Elapsed                 float64        `json:"elapsed_seconds"`
	Throughput              float64        `json:"successful_ops_per_second"`
	MeanLatencyMS           float64        `json:"mean_latency_ms_all_attempts"`
	SuccessfulMeanLatencyMS float64        `json:"mean_latency_ms_successful"`
	Stats                   statistics     `json:"statistics"`
	Clients                 []clientResult `json:"clients"`
	Error                   string         `json:"error,omitempty"`
	Sources                 []string       `json:"source_summaries,omitempty"`
}

func summarize(cfg settings, clients []clientResult) summary {
	result := summary{Settings: cfg, Complete: len(clients) == cfg.Clients, Clients: clients}
	for _, client := range clients {
		if result.Started.IsZero() || client.Started.Before(result.Started) {
			result.Started = client.Started
		}
		if client.Finished.After(result.Finished) {
			result.Finished = client.Finished
		}
		result.Complete = result.Complete && client.Complete
		result.Stats.add(client.Stats)
	}
	result.Elapsed = result.Finished.Sub(result.Started).Seconds()
	if result.Elapsed > 0 {
		result.Throughput = float64(result.Stats.Successful) / result.Elapsed
	}
	if result.Stats.Attempts > 0 {
		result.MeanLatencyMS = float64(result.Stats.LatencyNS) / float64(result.Stats.Attempts) / 1e6
	}
	if result.Stats.Successful > 0 {
		result.SuccessfulMeanLatencyMS = float64(result.Stats.SuccessfulLatencyNS) / float64(result.Stats.Successful) / 1e6
	}
	return result
}

type requestStream struct {
	random         *rand.Rand
	putFirst       bool
	value          []byte
	hotKeys        int
	hotProbability float64
}

func newStream(cfg settings, worker int) *requestStream {
	// Workload randomness excludes run-id so compared configurations can reuse
	// the same request sequence, while PUT values remain unique to each trial.
	identity := fmt.Sprintf("%s\x00%d", cfg.ClientID, worker)
	seed := sha256.Sum256([]byte(fmt.Sprintf("%d\x00%s", cfg.Seed, identity)))
	tag := sha256.Sum256([]byte(cfg.RunID + "\x00" + identity))
	value := make([]byte, cfg.Size)
	for offset := 0; offset < len(value); offset += len(tag) {
		copy(value[offset:], tag[:])
	}
	copy(value[:24], tag[:24])
	stream := &requestStream{random: rand.New(rand.NewSource(int64(binary.BigEndian.Uint64(seed[:8])))), value: value}
	if cfg.workload() == "hotspot" {
		stream.hotKeys, stream.hotProbability = cfg.HotKeys, cfg.HotProbability
	}
	return stream
}

func (s *requestStream) next(sequence uint64, keys int) (int, bool, []byte) {
	if sequence%2 == 0 {
		s.putFirst = s.random.Intn(2) == 0
	}
	put := s.putFirst
	if sequence%2 != 0 {
		put = !put
	}
	binary.BigEndian.PutUint64(s.value[24:32], sequence)
	if s.hotKeys > 0 {
		if s.random.Float64() < s.hotProbability {
			return s.random.Intn(s.hotKeys), put, s.value
		}
		return s.hotKeys + s.random.Intn(keys-s.hotKeys), put, s.value
	}
	return s.random.Intn(keys), put, s.value
}

type worker struct {
	id     int
	file   *os.File
	buffer *bufio.Writer
	csv    *csv.Writer
	stream *requestStream
}

func prepareWorker(cfg settings, id int) (*worker, error) {
	file, err := os.OpenFile(filepath.Join(cfg.Output, fmt.Sprintf("client-%03d.csv", id+1)), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	buffer := bufio.NewWriterSize(file, 1<<20)
	writer := csv.NewWriter(buffer)
	if err := writer.Write([]string{"sequence", "operation", "key", "start_offset_ns", "latency_ns", "status", "error", "key_group"}); err != nil {
		file.Close()
		return nil, err
	}
	return &worker{id: id, file: file, buffer: buffer, csv: writer, stream: newStream(cfg, id)}, nil
}

func validateReply(reply *pb.OperationReply, put bool, value []byte, size int) (string, string) {
	if reply == nil || reply.Record == nil {
		return "INVALID_RESPONSE", "missing record"
	}
	r := store.Record{Found: reply.Record.Found, Value: reply.Record.Value, Version: store.Version{
		Counter: reply.Record.GetVersion().GetCounter(), Writer: reply.Record.GetVersion().GetWriter()}}
	if err := r.Validate(); err != nil {
		return "INVALID_RESPONSE", err.Error()
	}
	if !r.Found {
		return "NOT_FOUND", "expected a preloaded key"
	}
	if len(r.Value) != size || (put && !bytes.Equal(r.Value, value)) {
		return "INVALID_RESPONSE", "unexpected value size or PUT response bytes"
	}
	return "OK", ""
}

func (w *worker) measure(ctx context.Context, cfg settings, keys []string, client pb.KVClient) clientResult {
	result := clientResult{ID: fmt.Sprintf("%s/%d", cfg.ClientID, w.id+1), Started: time.Now().UTC(), Stats: statistics{Errors: make(map[string]int64)}}
	// Use a separate monotonic timestamp: UTC conversion strips the monotonic clock.
	started := time.Now()
	for sequence := uint64(0); ctx.Err() == nil && time.Since(started) < cfg.Duration; sequence++ {
		index, put, value := w.stream.next(sequence, len(keys))
		request := &pb.OperationRequest{Key: keys[index]}
		operation := "GET"
		if put {
			operation, request.Value = "PUT", value
		}
		rpcCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
		invoked := time.Now()
		var reply *pb.OperationReply
		var err error
		if put {
			reply, err = client.Put(rpcCtx, request)
		} else {
			reply, err = client.Get(rpcCtx, request)
		}
		latency := time.Since(invoked)
		cancel()
		code, message := "OK", ""
		if err != nil {
			code, message = status.Code(err).String(), err.Error()
		} else {
			code, message = validateReply(reply, put, value, cfg.Size)
		}
		result.Stats.Attempts++
		result.Stats.LatencyNS += int64(latency)
		keyGroup := "uniform"
		if cfg.workload() == "hotspot" {
			if index < cfg.HotKeys {
				keyGroup = "hot"
				if put {
					result.Stats.HotPuts++
				} else {
					result.Stats.HotGets++
				}
			} else {
				keyGroup = "cold"
				if put {
					result.Stats.ColdPuts++
				} else {
					result.Stats.ColdGets++
				}
			}
		}
		if put {
			result.Stats.Puts++
		} else {
			result.Stats.Gets++
		}
		if code == "OK" {
			result.Stats.Successful++
			result.Stats.SuccessfulLatencyNS += int64(latency)
		} else {
			result.Stats.Errors[code]++
		}
		if err := w.csv.Write([]string{strconv.FormatUint(sequence, 10), operation, request.Key,
			strconv.FormatInt(invoked.Sub(started).Nanoseconds(), 10), strconv.FormatInt(latency.Nanoseconds(), 10), code, message, keyGroup}); err != nil {
			result.Error = err.Error()
			break
		}
	}
	result.Elapsed = time.Since(started).Seconds()
	result.Finished = result.Started.Add(time.Duration(result.Elapsed * float64(time.Second)))
	w.csv.Flush()
	if err := errors.Join(w.csv.Error(), w.buffer.Flush(), w.file.Close(), ctx.Err()); err != nil {
		result.Error = err.Error()
	}
	result.Complete = result.Error == "" && result.Elapsed >= cfg.Duration.Seconds()
	return result
}

func benchmark(parent context.Context, cfg settings, client pb.KVClient) (summary, error) {
	if err := cfg.validate(); err != nil {
		return summary{}, err
	}
	if err := os.MkdirAll(filepath.Dir(cfg.Output), 0o755); err != nil {
		return summary{}, err
	}
	if err := os.Mkdir(cfg.Output, 0o755); err != nil {
		return summary{}, fmt.Errorf("create a new result directory: %w", err)
	}
	keys := make([]string, cfg.Keys)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s-%06d", cfg.Prefix, i)
	}
	workers := make([]*worker, 0, cfg.Clients)
	for i := 0; i < cfg.Clients; i++ {
		w, err := prepareWorker(cfg, i)
		if err != nil {
			for _, prepared := range workers {
				prepared.file.Close()
			}
			return summary{}, err
		}
		workers = append(workers, w)
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	gate := make(chan struct{})
	results := make(chan clientResult, cfg.Clients)
	for _, w := range workers {
		go func() {
			<-gate
			result := w.measure(ctx, cfg, keys, client)
			if result.Error != "" {
				cancel()
			}
			results <- result
		}()
	}
	startErr := waitForStart(ctx, cfg.StartAt)
	if startErr != nil {
		cancel()
	}
	close(gate)
	clients := make([]clientResult, 0, cfg.Clients)
	for range cfg.Clients {
		clients = append(clients, <-results)
	}
	result := summarize(cfg, clients)
	if startErr != nil {
		result.Error = startErr.Error()
	}
	if err := writeJSON(filepath.Join(cfg.Output, "summary.json"), result); err != nil {
		return result, err
	}
	return result, nil
}
