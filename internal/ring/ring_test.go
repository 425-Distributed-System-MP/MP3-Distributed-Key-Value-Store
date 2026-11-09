package ring

import (
	"slices"
	"testing"
)

func TestStableDistinctSuccessorsAndWraparound(t *testing.T) {
	addresses := []string{"a:1", "b:1", "c:1", "d:1", "e:1", "f:1"}
	r, err := New(addresses, 5)
	if err != nil {
		t.Fatal(err)
	}
	slices.Reverse(addresses)
	other, err := New(addresses, 5)
	if err != nil {
		t.Fatal(err)
	}
	if r.Digest() != other.Digest() || !slices.Equal(r.Nodes(), other.Nodes()) {
		t.Fatal("placement depends on input ordering")
	}
	for _, key := range []string{"a", "b", "c", "wrap", "\x00"} {
		replicas := r.Replicas(key)
		if len(replicas) != r.ReplicationFactor() || !slices.Equal(replicas, other.Replicas(key)) {
			t.Fatal("unstable replicas")
		}
		seen := make(map[string]bool)
		for _, n := range replicas {
			if seen[n.Addr] {
				t.Fatal("duplicate replica")
			}
			seen[n.Addr] = true
		}
		for _, n := range r.nodes {
			if n.ID >= Hash(key) && n.ID < replicas[0].ID {
				t.Fatal("skipped the first successor")
			}
		}
	}
	if _, err := New(addresses[:4], 5); err == nil {
		t.Fatal("accepted fewer than 5 nodes")
	}
	addresses[0] = addresses[1]
	if _, err := New(addresses, 5); err == nil {
		t.Fatal("accepted duplicate nodes")
	}
}

func TestReplicationFactorSizesTheReplicasAndTheQuorum(t *testing.T) {
	addresses := []string{"a:1", "b:1", "c:1", "d:1", "e:1"}
	for factor, quorum := range map[int]int{1: 1, 3: 2, 4: 3, 5: 3} {
		r, err := New(addresses, factor)
		if err != nil {
			t.Fatal(err)
		}
		if got := len(r.Replicas("k")); got != factor || r.ReplicationFactor() != factor || r.Quorum() != quorum {
			t.Fatalf("factor %d: got %d replicas and quorum %d, want quorum %d", factor, got, r.Quorum(), quorum)
		}
	}
	if _, err := New(addresses, 0); err == nil {
		t.Fatal("accepted a replication factor of 0")
	}
	three, _ := New(addresses, 3)
	five, _ := New(addresses, 5)
	if three.Digest() == five.Digest() {
		t.Fatal("nodes with different replication factors share a ring digest")
	}
}
