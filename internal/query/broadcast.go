package query

import (
	"context"
	"errors"
	"time"

	"MP3-Distributed-Key-Value-Store/mp2/logging"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrTimeout means the timeout passed before enough replicas answered.
var ErrTimeout = errors.New("timeout")

// ErrUnavailable means a quorum cannot be reached: there are fewer replicas than
// the quorum, or enough of them failed outright. If any failure was a timeout it
// is ErrTimeout instead, since that replica may only be slow.
var ErrUnavailable = errors.New("quorum unavailable")

// Response is one replica's answer to the operation: Value on success, Err otherwise.
type Response[T any] struct {
	Replica string
	Value   T
	Err     error
}

type Operation[T any] func(ctx context.Context, replica string) (T, error)

// Broadcast calls every replica and returns once quorum is reached, or ctx is done.
// ctx only ends the wait: the calls themselves are not cancelled with it.
// Each call has its own op timeout, so calls still in flight finish after Broadcast returns;
// their responses, failures included, arrive on the lateResponses channel, which is closed when every replica has answered or timed out.
func Broadcast[T any](ctx context.Context, replicas []string, quorum int, timeout time.Duration, operation Operation[T]) ([]Response[T], <-chan Response[T], error) {
	replicaCount := len(replicas)

	// Room for every response, so no goroutine ever blocks on send.
	responses := make(chan Response[T], replicaCount)
	for _, replica := range replicas {
		go func(replica string) {
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			value, err := operation(ctx, replica)
			if err != nil {
				logging.LogSystem(logging.Error, "request to %s failed: %v", replica, err)
			}
			responses <- Response[T]{Replica: replica, Value: value, Err: err}
		}(replica)
	}

	deadline := time.NewTimer(timeout)
	defer deadline.Stop()

	var successes []Response[T]
	answered := 0
	timedOut := false
	var err error
	if replicaCount < quorum {
		err = ErrUnavailable
	}
	for len(successes) < quorum && err == nil {
		select {
		case response := <-responses:
			answered++
			if response.Err == nil {
				successes = append(successes, response)
			} else if isTimeout(response.Err) {
				timedOut = true
			}
			if len(successes) < quorum && answered == replicaCount {
				// Replicas that timed out make this a timeout, not unavailable.
				err = ErrUnavailable
				if timedOut {
					err = ErrTimeout
				}
			}
		case <-deadline.C:
			err = ErrTimeout
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	if len(successes) >= quorum {
		err = nil
	} else {
		logging.LogSystem(logging.Error, "only %d of %d required replicas answered in time", len(successes), quorum)
	}

	lateResponses := make(chan Response[T], replicaCount)
	go func() {
		defer close(lateResponses)
		for ; answered < replicaCount; answered++ {
			lateResponses <- <-responses
		}
	}()
	return successes, lateResponses, err
}

// isTimeout reports whether err is a call that ran out of time, locally or in gRPC.
func isTimeout(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded
}
