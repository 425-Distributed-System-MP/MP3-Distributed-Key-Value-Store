package kvtest

import (
	"sync"

	"MP3-Distributed-Key-Value-Store/api/pb"

	"google.golang.org/protobuf/proto"
)

// memStore stands in for the durable store until the fixture can run on it
// (internal/store needs flock, which Windows lacks). It keeps the newest record
// per key, as the real store does.
type memStore struct {
	mu      sync.RWMutex
	records map[string]*pb.Record
}

func newMemStore() *memStore {
	return &memStore{records: make(map[string]*pb.Record)}
}

// update stores a copy of incoming unless the store already holds a version of
// key that is at least as new, and returns the record the store holds after.
func (s *memStore) update(key string, incoming *pb.Record) *pb.Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.records[key]; !ok || newer(incoming.GetVersion(), existing.GetVersion()) {
		s.records[key] = proto.Clone(incoming).(*pb.Record)
	}
	return proto.Clone(s.records[key]).(*pb.Record)
}

// set replaces the record under key even if it is newer; Fixture.Stale uses it
// to plant an older record.
func (s *memStore) set(key string, record *pb.Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records[key] = proto.Clone(record).(*pb.Record)
}

// get returns a copy of the record stored under key, or a not-found record.
func (s *memStore) get(key string) *pb.Record {
	s.mu.RLock()
	defer s.mu.RUnlock()
	record, ok := s.records[key]
	if !ok {
		return &pb.Record{}
	}
	return proto.Clone(record).(*pb.Record)
}

// newer reports whether a is a later version than b: the higher counter wins
// and writer IDs break ties.
func newer(a, b *pb.Version) bool {
	if a.GetCounter() != b.GetCounter() {
		return a.GetCounter() > b.GetCounter()
	}
	return a.GetWriter() > b.GetWriter()
}
