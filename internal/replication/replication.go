package replication

import (
	"context"

	"MP3-Distributed-Key-Value-Store/internal/ring"
	"MP3-Distributed-Key-Value-Store/internal/store"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Reply is one replica's answer.
type Reply struct {
	Node   string
	Record store.Record
}

// Transport sends a request to one replica. Production uses gRPC; tests can
// substitute their own to delay or drop calls.
type Transport interface {
	Query(context.Context, string, string, string) (Reply, error)
	Update(context.Context, string, string, string, store.Record) (Reply, error)
}

type Result struct {
	Record        store.Record
	KeyID         string
	Acknowledgers []string
}

// NewResult is the result of an operation on key that settled on r.
func NewResult(key string, r store.Record, replies []Reply) Result {
	result := Result{Record: r.Clone(), KeyID: ring.Hash(key)}
	for _, reply := range replies {
		result.Acknowledgers = append(result.Acknowledgers, reply.Node)
	}
	return result
}

// Maximum is the highest-version record among replies.
func Maximum(replies []Reply) store.Record {
	var latest store.Record
	for _, r := range replies {
		if r.Record.Version.Compare(latest.Version) > 0 {
			latest = r.Record
		}
	}
	return latest
}

func CheckKey(key string) error {
	if key == "" {
		return status.Error(codes.InvalidArgument, "key must not be empty")
	}
	return nil
}
