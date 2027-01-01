package agnt5

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// errHungNode is what a worker gets when the runtime node behind the
// coordinator stops answering: the coordinator's own call times out, and its
// gRPC library reports that timeout as CANCELLED.
var errHungNode = status.Error(codes.Canceled, "Timeout expired")

// hungNodeClient records each call, then answers the first `hung` of each kind
// as a hung runtime node would. The caller can't tell whether they landed.
type hungNodeClient struct {
	writesEngineClient
	hung int
	// onHung, when set, runs before a call is answered as hung.
	onHung func()
}

func (c *hungNodeClient) answerHung(call int) error {
	if call > c.hung {
		return nil
	}
	if c.onHung != nil {
		c.onHung()
	}
	return errHungNode
}

func (c *hungNodeClient) WriteActivations(ctx context.Context, request *pb.WriteActivationsRequest, opts ...grpc.CallOption) (*pb.WriteActivationsResponse, error) {
	response, err := c.writesEngineClient.WriteActivations(ctx, request, opts...)
	if hung := c.answerHung(len(c.writes)); hung != nil {
		return nil, hung
	}
	return response, err
}

func (c *hungNodeClient) BeginActivation(ctx context.Context, request *pb.BeginActivationRequest, opts ...grpc.CallOption) (*pb.BeginActivationResponse, error) {
	response, err := c.writesEngineClient.BeginActivation(ctx, proto.Clone(request).(*pb.BeginActivationRequest), opts...)
	if hung := c.answerHung(len(c.begins)); hung != nil {
		return nil, hung
	}
	return response, err
}

func (c *hungNodeClient) CompleteActivation(ctx context.Context, request *pb.CompleteActivationRequest, opts ...grpc.CallOption) (*pb.CompleteActivationResponse, error) {
	response, err := c.writesEngineClient.CompleteActivation(ctx, proto.Clone(request).(*pb.CompleteActivationRequest), opts...)
	if hung := c.answerHung(len(c.completes)); hung != nil {
		return nil, hung
	}
	return response, err
}

func (c *hungNodeClient) FailActivation(ctx context.Context, request *pb.FailActivationRequest, opts ...grpc.CallOption) (*pb.FailActivationResponse, error) {
	response, err := c.writesEngineClient.FailActivation(ctx, proto.Clone(request).(*pb.FailActivationRequest), opts...)
	if hung := c.answerHung(len(c.fails)); hung != nil {
		return nil, hung
	}
	return response, err
}

// requireSameBytes fails unless the runtime could match a resend to the first
// send, which it does only on identical bytes.
func requireSameBytes[M proto.Message](t *testing.T, sent []M) {
	t.Helper()
	if len(sent) != 2 {
		t.Fatalf("sent %d times, want the first send and one resend", len(sent))
	}
	deterministic := proto.MarshalOptions{Deterministic: true}
	first, _ := deterministic.Marshal(sent[0])
	second, _ := deterministic.Marshal(sent[1])
	if !bytes.Equal(first, second) {
		t.Fatalf("resend differs from the first send:\n%v\n%v", sent[0], sent[1])
	}
}

// A step write a hung node didn't answer goes again with the same bytes, and
// the body runs once.
func TestStepWriteGoesAgainWhenAHungNodeCancelsIt(t *testing.T) {
	client := &hungNodeClient{hung: 1}
	ctx := newWritesTestContext(client, "run-1", true)
	seen := &attemptsSeen{}
	out, err := Step(ctx, "load", seen.body("loaded"))
	if err != nil || out != "loaded" || len(seen.attempts) != 1 {
		t.Fatalf("step = %q, %v after runs %v; want the body once", out, err, seen.attempts)
	}
	requireSameBytes(t, client.writes)
	if _, begins, completes := client.counts(); begins != 0 || completes != 0 {
		t.Fatalf("begins=%d completes=%d, want no classic calls", begins, completes)
	}
}

// The begin and the completion of a classic step go again the same way.
func TestClassicStepGoesAgainWhenAHungNodeCancelsItsCalls(t *testing.T) {
	client := &hungNodeClient{hung: 1}
	ctx := newWritesTestContext(client, "run-1", false)
	seen := &attemptsSeen{}
	out, err := Step(ctx, "load", seen.body("loaded"))
	if err != nil || out != "loaded" || len(seen.attempts) != 1 {
		t.Fatalf("step = %q, %v after runs %v; want the body once", out, err, seen.attempts)
	}
	requireSameBytes(t, client.begins)
	requireSameBytes(t, client.completes)
}

// So does the failure of a classic step, which keeps the body's own error.
func TestClassicStepFailureGoesAgainWhenAHungNodeCancelsIt(t *testing.T) {
	client := &hungNodeClient{hung: 1}
	ctx := newWritesTestContext(client, "run-1", false)
	boom := errors.New("boom")
	runs := 0
	_, err := Step(ctx, "load", func(*Context) (string, error) {
		runs++
		return "", boom
	})
	if err != boom || runs != 1 {
		t.Fatalf("err = %v after %d runs, want the body's error after one", err, runs)
	}
	requireSameBytes(t, client.fails)
}

// The caller's own cancellation ends the step: nothing goes again, and it is
// still reported as a cancellation.
func TestCallersCancellationStopsAClassicStep(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := &hungNodeClient{hung: 100, onHung: cancel}
	ctx := newWritesTestContextIn(parent, newFastWriter(client), "run-1", false)
	seen := &attemptsSeen{}
	_, err := Step(ctx, "load", seen.body("loaded"))
	if !errors.Is(err, ErrActivationCancelled) || len(seen.attempts) != 0 {
		t.Fatalf("err = %v after runs %v, want a cancellation before the body", err, seen.attempts)
	}
	if _, begins, _ := client.counts(); begins != 1 {
		t.Fatalf("begins = %d, want no resend once the caller cancelled", begins)
	}
}

// The same under a step write: the step stops waiting and the queued write is
// dropped instead of going again.
func TestCallersCancellationStopsAStepWrite(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := &hungNodeClient{hung: 100, onHung: cancel}
	writer := newFastWriter(client)
	ctx := newWritesTestContextIn(parent, writer, "run-1", true)
	seen := &attemptsSeen{}
	_, err := Step(ctx, "load", seen.body("loaded"))
	if !errors.Is(err, context.Canceled) || len(seen.attempts) != 1 {
		t.Fatalf("err = %v after runs %v, want context.Canceled after one run", err, seen.attempts)
	}
	// The batcher forgets the run once its cancelled write is dropped.
	waitForWrites(t, func() bool {
		writer.writes.mu.Lock()
		defer writer.writes.mu.Unlock()
		return len(writer.writes.runs) == 0 && writer.writes.calls == 0
	})
	if writes, begins, _ := client.counts(); writes != 1 || begins != 0 {
		t.Fatalf("writes=%d begins=%d, want one write and nothing after the cancellation", writes, begins)
	}
}

// A node that stays hung leaves the outcome unknown. Nobody cancelled the
// step, so it must not be reported as cancelled.
func TestClassicStepOnANodeThatStaysHungHasAnUnknownOutcome(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &hungNodeClient{hung: 1000}
		writer := newFastWriter(client)
		defer close(writer.streamOps)
		ctx := newWritesTestContextOn(writer, "run-1", false)
		seen := &attemptsSeen{}
		start := time.Now()
		_, err := Step(ctx, "load", seen.body("loaded"))
		if !errors.Is(err, ErrActivationUnknownOutcome) || errors.Is(err, ErrActivationCancelled) || len(seen.attempts) != 0 {
			t.Fatalf("err = %v after runs %v, want an unknown outcome before the body", err, seen.attempts)
		}
		if took := time.Since(start); took != activationRetryFor {
			t.Fatalf("gave up after %v, want %v", took, activationRetryFor)
		}
	})
}

// A closed connection also reads as CANCELLED, but it won't come back, so
// sending on it again only delays the worker's shutdown.
func TestActivationCallOnAClosedConnectionIsNotRetried(t *testing.T) {
	conn, err := grpc.NewClient("passthrough:///unused", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = pb.NewEngineServiceClient(conn).BeginActivation(context.Background(), &pb.BeginActivationRequest{})
	if status.Code(err) != codes.Canceled {
		t.Fatalf("closed connection answered %v, want CANCELLED", err)
	}
	if isRetryableActivationRPCError(err) {
		t.Fatalf("%v must not be retried", err)
	}
	if mapped := activationRPCError(context.Background(), "BeginActivation", err); !errors.Is(mapped, ErrActivationCancelled) {
		t.Fatalf("mapped = %v, want a cancellation", mapped)
	}
}
