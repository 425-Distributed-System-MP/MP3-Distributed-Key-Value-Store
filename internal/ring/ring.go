// Package ring implements immutable consistent hashing. Failures never change
// placement: availability is established by RPCs, not by shrinking the ring.
package ring

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
)

type Node struct {
	Addr string `json:"addr"`
	ID   string `json:"id"`
}

type Ring struct {
	nodes   []Node
	rfactor int
	digest  string
}

func Hash(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

// New builds the ring of addresses. Every key is placed on replicationFactor nodes.
func New(addresses []string, replicationFactor int) (*Ring, error) {
	if replicationFactor < 1 || len(addresses) < replicationFactor {
		return nil, fmt.Errorf("need at least %d configured nodes", max(replicationFactor, 1))
	}
	r := &Ring{rfactor: replicationFactor}
	seen := make(map[string]bool)
	for _, addr := range addresses {
		if addr == "" || seen[addr] {
			return nil, fmt.Errorf("empty or duplicate node address %q", addr)
		}
		seen[addr] = true
		r.nodes = append(r.nodes, Node{Addr: addr, ID: Hash(addr)})
	}
	slices.SortFunc(r.nodes, func(a, b Node) int { return strings.Compare(a.ID, b.ID) })
	canonical := make([]string, len(r.nodes))
	for i, n := range r.nodes {
		canonical[i] = n.Addr
	}
	r.digest = Hash(fmt.Sprintf("%d\n%s", replicationFactor, strings.Join(canonical, "\n")))
	return r, nil
}

func (r *Ring) Nodes() []Node  { return slices.Clone(r.nodes) }
func (r *Ring) Digest() string { return r.digest }

func (r *Ring) ReplicationFactor() int { return r.rfactor }

// Quorum is a majority of a key's replicas.
func (r *Ring) Quorum() int { return r.rfactor/2 + 1 }

func (r *Ring) Contains(addr string) bool {
	return slices.ContainsFunc(r.nodes, func(n Node) bool { return n.Addr == addr })
}

func (r *Ring) Replicas(key string) []Node {
	id := Hash(key)
	i, _ := slices.BinarySearchFunc(r.nodes, id, func(n Node, id string) int { return strings.Compare(n.ID, id) })
	nodes := make([]Node, r.rfactor)
	for j := range nodes {
		nodes[j] = r.nodes[(i+j)%len(r.nodes)]
	}
	return nodes
}

func (r *Ring) IsReplica(key, addr string) bool {
	return slices.ContainsFunc(r.Replicas(key), func(n Node) bool { return n.Addr == addr })
}
