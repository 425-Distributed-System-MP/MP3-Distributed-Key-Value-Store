// Package store provides per-key durable, monotone registers. No lock is held
// across keys. Each replacement fsyncs its temporary file, renames it, then
// fsyncs the directory before the new state can be read or acknowledged.
package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"

	"MP3-Distributed-Key-Value-Store/internal/ring"
)

const MaxValueSize = 1 << 20

type Version struct {
	Counter uint64 `json:"counter"`
	Writer  string `json:"writer"`
}

func (v Version) Compare(other Version) int {
	if v.Counter < other.Counter {
		return -1
	}
	if v.Counter > other.Counter {
		return 1
	}
	return strings.Compare(v.Writer, other.Writer)
}

func (v Version) String() string { return fmt.Sprintf("(%d,%s)", v.Counter, v.Writer) }

type Record struct {
	Found   bool    `json:"found"`
	Value   []byte  `json:"value"`
	Version Version `json:"version"`
}

func (r Record) Clone() Record { r.Value = bytes.Clone(r.Value); return r }
func (r Record) Validate() error {
	if len(r.Value) > MaxValueSize {
		return fmt.Errorf("value exceeds 1 MiB")
	}
	if r.Found {
		if r.Version.Counter == 0 || r.Version.Writer == "" {
			return errors.New("value has no valid version")
		}
	} else if r.Version != (Version{}) || len(r.Value) != 0 {
		return errors.New("NOT_FOUND must have the bottom version and no bytes")
	}
	return nil
}

type diskEntry struct {
	Key    string `json:"key"`
	Record Record `json:"record"`
	// Reserved on the coordinating VM before sending a new tag. This prevents
	// tag reuse after a crash even if the previous write reached only a minority.
	WriterCounter uint64 `json:"writer_counter"`
}

type entry struct {
	mu   sync.RWMutex
	data diskEntry
	err  error // fail closed after a disk error with an uncertain commit outcome
}

type Store struct {
	root    string // the data directory;
	dir     string
	entries sync.Map // key -> *entry; per-key locks protect both memory and disk
	lock    *os.File
}

// Open recovers all records before returning and rejects another process using
// the same directory or a changed identity/ring. Ordinary restart never clears data.
func Open(dir, identity string) (*Store, error) {
	if err := os.MkdirAll(filepath.Join(dir, "records"), 0o755); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "LOCK"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("data directory already in use: %w", err)
	}
	s := &Store{root: dir, dir: filepath.Join(dir, "records"), lock: lock}
	ok := false
	defer func() {
		if !ok {
			s.Close()
		}
	}()
	manifest := filepath.Join(dir, "IDENTITY")
	data, err := os.ReadFile(manifest)
	if errors.Is(err, os.ErrNotExist) {
		err = atomicWrite(manifest, []byte(identity))
	} else if err == nil && string(data) != identity {
		err = errors.New("stored node/ring identity differs from configuration; restore the original configuration")
	}
	if err != nil {
		return nil, err
	}
	files, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	for _, f := range files {
		if strings.HasPrefix(f.Name(), ".pending-") { // uncommitted temporary file
			if err := os.Remove(filepath.Join(s.dir, f.Name())); err != nil {
				return nil, err
			}
			continue
		}
		if f.IsDir() || !strings.HasSuffix(f.Name(), ".json") {
			return nil, fmt.Errorf("unexpected storage entry %s", f.Name())
		}
		data, err := os.ReadFile(filepath.Join(s.dir, f.Name()))
		if err != nil {
			return nil, err
		}
		var d diskEntry
		if err := json.Unmarshal(data, &d); err != nil {
			return nil, fmt.Errorf("recover %s: %w", f.Name(), err)
		}
		if ring.Hash(d.Key)+".json" != f.Name() {
			return nil, fmt.Errorf("storage key mismatch in %s", f.Name())
		}
		if err := d.Record.Validate(); err != nil {
			return nil, fmt.Errorf("recover %s: %w", f.Name(), err)
		}
		s.entries.Store(d.Key, &entry{data: d})
	}
	ok = true
	return s, nil
}

// Clear deletes every record and writer counter, key by key under that key's
// lock. A key whose file cannot be removed keeps its data, and Clear returns the
// error after the rest.
func (s *Store) Clear() error {
	var failed error
	s.entries.Range(func(_, v any) bool {
		e := v.(*entry)
		e.mu.Lock()
		defer e.mu.Unlock()
		err := os.Remove(filepath.Join(s.dir, ring.Hash(e.data.Key)+".json"))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			failed = fmt.Errorf("clear %q: %w", e.data.Key, err)
			return true
		}
		e.data = diskEntry{Key: e.data.Key}
		e.err = nil
		return true
	})
	return failed
}

// Close is called only after requests have stopped.
func (s *Store) Close() error {
	if s.lock == nil {
		return nil
	}
	err := s.lock.Close() // closing the descriptor releases flock
	s.lock = nil
	return err
}

func (s *Store) get(key string) *entry {
	if v, ok := s.entries.Load(key); ok {
		return v.(*entry)
	}
	v, _ := s.entries.LoadOrStore(key, &entry{data: diskEntry{Key: key}})
	return v.(*entry)
}

func (s *Store) Read(key string) (Record, error) {
	e := s.get(key)
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.data.Record.Clone(), e.err
}

func (s *Store) Reserve(key string, observed uint64) (uint64, error) {
	e := s.get(key)
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.err != nil {
		return 0, e.err
	}
	next := max(observed, e.data.WriterCounter)
	if next == math.MaxUint64 {
		return 0, errors.New("version counter exhausted")
	}
	d := e.data
	d.WriterCounter = next + 1
	if err := s.save(e, d); err != nil {
		return 0, err
	}
	return d.WriterCounter, nil
}

// Update acknowledges an older tag too: a replica already holding a higher
// durable tag satisfies ABD's write-back condition without rolling it back.
func (s *Store) Update(key string, incoming Record) (Record, error) {
	if err := incoming.Validate(); err != nil {
		return Record{}, err
	}
	e := s.get(key)
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.err != nil {
		return Record{}, e.err
	}
	cmp := incoming.Version.Compare(e.data.Record.Version)
	if cmp == 0 && (incoming.Found != e.data.Record.Found || !bytes.Equal(incoming.Value, e.data.Record.Value)) {
		return Record{}, errors.New("same version has conflicting values")
	}
	if cmp > 0 {
		d := e.data
		d.Record = incoming.Clone()
		if err := s.save(e, d); err != nil {
			return Record{}, err
		}
	}
	return e.data.Record.Clone(), nil
}

func (s *Store) save(e *entry, d diskEntry) error {
	data, err := json.Marshal(d)
	if err == nil {
		err = atomicWrite(filepath.Join(s.dir, ring.Hash(d.Key)+".json"), data)
	}
	if err != nil {
		e.err = fmt.Errorf("persist %q: %w", d.Key, err)
		return e.err
	}
	e.data = d
	return nil
}

// Keys excludes writer-only metadata at coordinators that are not replicas.
func (s *Store) Keys() []string {
	var keys []string
	s.entries.Range(func(k, v any) bool {
		e := v.(*entry)
		e.mu.RLock()
		if e.err == nil && e.data.Record.Found {
			keys = append(keys, k.(string))
		}
		e.mu.RUnlock()
		return true
	})
	slices.Sort(keys)
	return keys
}

func atomicWrite(path string, data []byte) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
