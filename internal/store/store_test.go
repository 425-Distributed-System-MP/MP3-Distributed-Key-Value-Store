package store

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestRecoveryAndWriterReservation(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, "node/ring")
	if err != nil {
		t.Fatal(err)
	}
	r := Record{Found: true, Value: []byte{0, 255, 0}, Version: Version{Counter: 7, Writer: "writer"}}
	if _, err := s.Update("k", r); err != nil {
		t.Fatal(err)
	}
	if next, err := s.Reserve("unreplicated", 8); err != nil || next != 9 {
		t.Fatalf("reserve: %d %v", next, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(dir, "node/ring")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	got, err := s.Read("k")
	if err != nil || !got.Found || !bytes.Equal(got.Value, r.Value) || got.Version != r.Version {
		t.Fatalf("recovered %+v: %v", got, err)
	}
	if next, err := s.Reserve("unreplicated", 0); err != nil || next != 10 {
		t.Fatalf("reused reserved counter: %d %v", next, err)
	}
	if keys := s.Keys(); len(keys) != 1 || keys[0] != "k" {
		t.Fatalf("writer metadata listed as data: %v", keys)
	}
}

func TestEmptyValueAndMonotoneUpdates(t *testing.T) {
	s, err := Open(t.TempDir(), "id")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	missing, err := s.Read("k")
	if err != nil || missing.Found {
		t.Fatalf("missing: %+v %v", missing, err)
	}
	empty := Record{Found: true, Version: Version{Counter: 2, Writer: "w"}}
	if _, err := s.Update("k", empty); err != nil {
		t.Fatal(err)
	}
	old := Record{Found: true, Value: []byte("old"), Version: Version{Counter: 1, Writer: "w"}}
	if got, err := s.Update("k", old); err != nil || !got.Found || len(got.Value) != 0 || got.Version != empty.Version {
		t.Fatalf("rollback: %+v %v", got, err)
	}
	conflict := empty
	conflict.Value = []byte("conflict")
	if _, err := s.Update("k", conflict); err == nil {
		t.Fatal("same tag accepted different value")
	}
}

func TestDiskErrorCannotBeAcknowledgedOrRead(t *testing.T) {
	s, err := Open(t.TempDir(), "id")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// Rename the real records directory and replace its pathname with a file.
	// This forces persistence failure even when tests run with elevated privileges.
	if err := os.Rename(s.dir, s.dir+"-old"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.dir, []byte("blocked"), 0o600); err != nil {
		t.Fatal(err)
	}
	r := Record{Found: true, Value: []byte("v"), Version: Version{Counter: 1, Writer: "w"}}
	if _, err := s.Update("k", r); err == nil {
		t.Fatal("acknowledged failed persistence")
	}
	if _, err := s.Read("k"); err == nil {
		t.Fatal("served a key with uncertain disk state")
	}
}

func TestRejectsWrongIdentityConcurrentProcessAndCorruptRecord(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, "id")
	if err != nil {
		t.Fatal(err)
	}
	if other, err := Open(dir, "id"); err == nil {
		other.Close()
		t.Fatal("opened a directory already in use")
	}
	s.Close()
	if other, err := Open(dir, "different"); err == nil {
		other.Close()
		t.Fatal("accepted changed ring/identity")
	}
	if err := os.WriteFile(filepath.Join(dir, "records", "corrupt.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if other, err := Open(dir, "id"); err == nil {
		other.Close()
		t.Fatal("served before successfully recovering records")
	}
}

func TestClearDeletesRecordsAndCountersOnDiskAndInMemory(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, "id")
	if err != nil {
		t.Fatal(err)
	}
	r := Record{Found: true, Value: []byte("v"), Version: Version{Counter: 3, Writer: "w"}}
	if _, err := s.Update("k", r); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Reserve("k", 5); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteMode(ModeRecord{Mode: "strong", Version: 4}); err != nil {
		t.Fatal(err)
	}

	if err := s.Clear(); err != nil {
		t.Fatalf("Clear returned error: %v", err)
	}
	if got, _ := s.Read("k"); got.Found || len(s.Keys()) != 0 {
		t.Fatalf("expected nothing after Clear, got %+v and keys %v", got, s.Keys())
	}
	if next, err := s.Reserve("k", 0); err != nil || next != 1 {
		t.Fatalf("expected the writer counter to restart, got %d %v", next, err)
	}
	s.Close()

	s, err = Open(dir, "id")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got, _ := s.Read("k"); got.Found {
		t.Fatalf("expected the cleared record to stay gone after a restart, got %+v", got)
	}
	if mode, found, err := s.ReadMode(); err != nil || !found || mode.Version != 4 {
		t.Fatalf("expected Clear to leave the saved mode, got %+v %v %v", mode, found, err)
	}
}

func TestClearWhileWritingKeepsMemoryAndDiskTogether(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, "id")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 200 {
			s.Update("k", Record{Found: true, Value: []byte("v"), Version: Version{Counter: uint64(i + 1), Writer: "w"}})
		}
	}()
	for range 20 {
		if err := s.Clear(); err != nil {
			t.Fatal(err)
		}
	}
	<-done
	before, _ := s.Read("k")
	s.Close()

	s, err = Open(dir, "id")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if after, _ := s.Read("k"); after.Found != before.Found || after.Version != before.Version {
		t.Fatalf("expected disk to match memory after Clear, memory %+v disk %+v", before, after)
	}
}

func TestModeRecordRoundTrips(t *testing.T) {
	s, err := Open(t.TempDir(), "id")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, found, err := s.ReadMode(); err != nil || found {
		t.Fatalf("expected no saved mode at first, got found=%v %v", found, err)
	}
	want := ModeRecord{Mode: "eventual-norr", Version: 9}
	if err := s.WriteMode(want); err != nil {
		t.Fatal(err)
	}
	if got, found, err := s.ReadMode(); err != nil || !found || got != want {
		t.Fatalf("expected %+v, got %+v found=%v %v", want, got, found, err)
	}
}
