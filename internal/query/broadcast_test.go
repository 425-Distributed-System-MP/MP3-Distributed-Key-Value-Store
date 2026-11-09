package query

import (
	"context"
	"errors"
	"testing"
	"time"
)

func answer(_ context.Context, replica string) (string, error) { return replica, nil }

func collectLateResponses(lateResponses <-chan Response[string]) []Response[string] {
	var responses []Response[string]
	for response := range lateResponses {
		responses = append(responses, response)
	}
	return responses
}

func TestReturnsOnceQuorumAnswersAndDeliversTheRestLate(t *testing.T) {
	successes, lateResponses, err := Broadcast(context.Background(), []string{"a", "b", "c", "d", "e"}, 2, time.Second, answer)
	if err != nil || len(successes) != 2 {
		t.Fatalf("expected 2 responses and no error, got %d, %v", len(successes), err)
	}
	if collected := collectLateResponses(lateResponses); len(collected) != 3 {
		t.Fatalf("expected 3 late responses, got %d", len(collected))
	}
}

func TestTimesOutWhenTooFewReplicasAnswer(t *testing.T) {
	operation := func(ctx context.Context, replica string) (string, error) {
		if replica == "a" {
			return replica, nil
		}
		<-ctx.Done()
		return "", ctx.Err()
	}
	start := time.Now()
	successes, lateResponses, err := Broadcast(context.Background(), []string{"a", "b", "c", "d", "e"}, 2, 100*time.Millisecond, operation)
	if !errors.Is(err, ErrTimeout) || len(successes) != 1 {
		t.Fatalf("expected ErrTimeout with 1 response, got %d, %v", len(successes), err)
	}
	if time.Since(start) < 90*time.Millisecond {
		t.Fatal("returned before the op timeout")
	}
	// A failure collected before the deadline fired is not late, so the late
	// channel holds up to the 4 silent replicas, all of them failures.
	for _, response := range collectLateResponses(lateResponses) {
		if response.Err == nil {
			t.Fatalf("expected only failures on the late channel, got a success from %s", response.Replica)
		}
	}
}

func TestFailedResponsesDoNotCount(t *testing.T) {
	operation := func(_ context.Context, replica string) (string, error) {
		if replica != "c" {
			return "", errors.New("replica down")
		}
		return replica, nil
	}
	successes, lateResponses, err := Broadcast(context.Background(), []string{"a", "b", "c"}, 2, time.Second, operation)
	if !errors.Is(err, ErrUnavailable) || len(successes) != 1 {
		t.Fatalf("expected ErrUnavailable with 1 success, got %d, %v", len(successes), err)
	}
	collectLateResponses(lateResponses)
}

func TestSlowResponseOutlivesTheReturn(t *testing.T) {
	operation := func(ctx context.Context, replica string) (string, error) {
		if replica == "slow" {
			time.Sleep(50 * time.Millisecond)
		}
		return replica, ctx.Err()
	}
	successes, lateResponses, err := Broadcast(context.Background(), []string{"fast", "slow"}, 1, time.Second, operation)
	if err != nil || len(successes) != 1 || successes[0].Replica != "fast" {
		t.Fatalf("expected the fast response first, got %v, %v", successes, err)
	}
	collected := collectLateResponses(lateResponses)
	if len(collected) != 1 || collected[0].Replica != "slow" || collected[0].Err != nil {
		t.Fatalf("expected the slow replica to finish successfully after the return, got %v", collected)
	}
}

func TestUnavailableWhenThereAreFewerReplicasThanTheQuorum(t *testing.T) {
	successes, lateResponses, err := Broadcast(context.Background(), []string{"a", "b"}, 3, time.Second, answer)
	if !errors.Is(err, ErrUnavailable) || len(successes) > 2 {
		t.Fatalf("expected ErrUnavailable, got %d successes, %v", len(successes), err)
	}
	collectLateResponses(lateResponses)
}

func TestReturnsWhenTheCallerIsDone(t *testing.T) {
	operation := func(ctx context.Context, replica string) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	start := time.Now()
	_, lateResponses, err := Broadcast(ctx, []string{"a", "b", "c"}, 2, 400*time.Millisecond, operation)
	if !errors.Is(err, context.Canceled) || time.Since(start) > 300*time.Millisecond {
		t.Fatalf("expected context.Canceled promptly, got %v after %v", err, time.Since(start))
	}
	collectLateResponses(lateResponses)
}

func TestEveryReplicaTimingOutIsATimeoutNotUnavailable(t *testing.T) {
	operation := func(ctx context.Context, _ string) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}
	for range 20 {
		successes, lateResponses, err := Broadcast(context.Background(), []string{"a", "b", "c"}, 2, 30*time.Millisecond, operation)
		if !errors.Is(err, ErrTimeout) || len(successes) != 0 {
			t.Fatalf("expected ErrTimeout, got %d successes, %v", len(successes), err)
		}
		collectLateResponses(lateResponses)
	}
}
