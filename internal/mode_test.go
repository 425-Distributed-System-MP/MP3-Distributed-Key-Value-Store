package mp3

import (
	"testing"
	"time"

	"MP3-Distributed-Key-Value-Store/internal/kvtest"
	"MP3-Distributed-Key-Value-Store/internal/store"
	"MP3-Distributed-Key-Value-Store/mp2/node"
)

// newSwitchCoordinator returns a Coordinator whose group is in mode at version 0
// and that has already applied it, with a record stored locally.
func newSwitchCoordinator(t *testing.T, f *kvtest.Fixture, mode node.Mode) (*Coordinator, *fakeMembership) {
	t.Helper()
	e := newTestCoordinator(t, f, 3, 3)
	group := &fakeMembership{addrs: f.Addrs(), mode: mode}
	e.opts.Membership = group
	e.appliedMode = store.ModeRecord{Mode: mode.String()}
	record := store.Record{Found: true, Value: []byte("v"), Version: store.Version{Counter: 5, Writer: "w"}}
	if _, err := e.opts.Store.Update("k", record); err != nil {
		t.Fatalf("Update returned error: %v", err)
	}
	return e, group
}

func TestPutsFollowTheMode(t *testing.T) {
	f := kvtest.New(t, 5)
	e, group := newSwitchCoordinator(t, f, node.Strong)
	addr := f.Addrs()[0]

	if _, err := put(e, "strong", "v"); err != nil {
		t.Fatalf("expected the Strong put to succeed, got %v", err)
	}
	// Strong reserves small counters; Eventual uses the clock in nanoseconds.
	if got := recordOn(t, e, addr, "strong"); got.Version.Counter >= 1<<32 {
		t.Fatalf("expected a Strong version counter, got %v", got.Version)
	}

	group.set(node.EventualNoRR, 1)
	if _, err := put(e, "eventual", "v"); err != nil {
		t.Fatalf("expected the Eventual put to succeed, got %v", err)
	}
	e.WaitForPropagation()
	if got := recordOn(t, e, addr, "eventual"); got.Version.Counter < 1<<32 {
		t.Fatalf("expected an Eventual version counter, got %v", got.Version)
	}
}

func TestSwitchingBetweenStrongAndEventualClearsTheStore(t *testing.T) {
	for _, tc := range []struct{ from, to node.Mode }{
		{node.Strong, node.EventualNoRR},
		{node.Strong, node.EventualRR},
		{node.EventualNoRR, node.Strong},
		{node.EventualRR, node.Strong},
	} {
		e, group := newSwitchCoordinator(t, kvtest.New(t, 5), tc.from)
		group.set(tc.to, 1)
		if err := e.SwitchMode(); err != nil {
			t.Fatalf("%s to %s: SwitchMode returned error: %v", tc.from, tc.to, err)
		}
		if keys := e.opts.Store.Keys(); len(keys) != 0 {
			t.Fatalf("%s to %s: expected the store to be cleared, got %v", tc.from, tc.to, keys)
		}
		if saved, _, _ := e.opts.Store.ReadMode(); saved.Mode != tc.to.String() || saved.Version != 1 {
			t.Fatalf("%s to %s: expected the new mode to be saved, got %+v", tc.from, tc.to, saved)
		}
	}
}

func TestSwitchingBetweenTheEventualModesKeepsTheStore(t *testing.T) {
	e, group := newSwitchCoordinator(t, kvtest.New(t, 5), node.EventualNoRR)
	group.set(node.EventualRR, 1)
	if err := e.SwitchMode(); err != nil {
		t.Fatalf("SwitchMode returned error: %v", err)
	}
	if keys := e.opts.Store.Keys(); len(keys) != 1 {
		t.Fatalf("expected the store to be kept, got %v", keys)
	}
	if saved, _, _ := e.opts.Store.ReadMode(); saved.Mode != "eventual-rr" {
		t.Fatalf("expected the new mode to be saved, got %+v", saved)
	}
}

func TestSwitchingToTheModeItIsInDoesNothing(t *testing.T) {
	e, _ := newSwitchCoordinator(t, kvtest.New(t, 5), node.Strong)
	if err := e.SwitchMode(); err != nil || len(e.opts.Store.Keys()) != 1 {
		t.Fatalf("expected the store to be kept, got %v and %v", e.opts.Store.Keys(), err)
	}
	if _, found, _ := e.opts.Store.ReadMode(); found {
		t.Fatal("expected nothing to be saved when the mode did not change")
	}
}

func TestRestartWithAStaleSavedModeClears(t *testing.T) {
	e, group := newSwitchCoordinator(t, kvtest.New(t, 5), node.Strong)
	if err := e.opts.Store.WriteMode(store.ModeRecord{Mode: "eventual-norr", Version: 1}); err != nil {
		t.Fatalf("WriteMode returned error: %v", err)
	}

	// The restarted node resumes the mode its data was written in, then the
	// group, which switched to Strong while it was down, tells it the new one.
	if err := e.ResumeMode(); err != nil {
		t.Fatalf("ResumeMode returned error: %v", err)
	}
	if mode, _ := group.Mode(); mode != node.EventualNoRR {
		t.Fatalf("expected the saved mode to be restored, got %s", mode)
	}
	group.set(node.Strong, 2)
	if err := e.SwitchMode(); err != nil || len(e.opts.Store.Keys()) != 0 {
		t.Fatalf("expected the store to be cleared, got %v and %v", e.opts.Store.Keys(), err)
	}
}

func TestRestartInTheSameModeKeepsTheData(t *testing.T) {
	e, _ := newSwitchCoordinator(t, kvtest.New(t, 5), node.Strong)
	if err := e.opts.Store.WriteMode(store.ModeRecord{Mode: "eventual-rr", Version: 4}); err != nil {
		t.Fatalf("WriteMode returned error: %v", err)
	}

	if err := e.ResumeMode(); err != nil {
		t.Fatalf("ResumeMode returned error: %v", err)
	}
	if err := e.SwitchMode(); err != nil || len(e.opts.Store.Keys()) != 1 {
		t.Fatalf("expected the data to be kept, got %v and %v", e.opts.Store.Keys(), err)
	}
}

func TestAnOperationInFlightDuringASwitchFinishesFirst(t *testing.T) {
	f := kvtest.New(t, 5)
	e, group := newSwitchCoordinator(t, f, node.EventualNoRR)
	for i := range 5 {
		f.Slow(i, 100*time.Millisecond)
	}

	got := make(chan error, 1)
	go func() {
		_, err := get(e, "k")
		got <- err
	}()
	time.Sleep(20 * time.Millisecond)
	group.set(node.Strong, 1)

	done := make(chan error, 1)
	go func() { done <- e.SwitchMode() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("SwitchMode returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected the switch to finish, not hang")
	}
	select {
	case err := <-got:
		if err != nil {
			t.Fatalf("expected the get in flight to finish, got %v", err)
		}
	default:
		t.Fatal("expected the get to have finished before the switch cleared the store")
	}
	if len(e.opts.Store.Keys()) != 0 {
		t.Fatal("expected the store to be cleared")
	}
}
