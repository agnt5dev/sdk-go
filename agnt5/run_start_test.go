package agnt5

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestRunStartNegotiation(t *testing.T) {
	const name = "a_name_for_tests"
	for _, mode := range []runStartMode{runStartNegotiated, runStartEnabled, runStartDisabled} {
		// Without a name nothing is offered, and only the switch turns it on.
		if got := runStartAdvertised(mode, ""); got != nil {
			t.Fatalf("mode %d advertised %v without a name", mode, got)
		}
		if got := runStartCommits(mode, "", []string{""}); got != (mode == runStartEnabled) {
			t.Fatalf("mode %d without a name commits = %v", mode, got)
		}
		on := mode != runStartDisabled
		if got := len(runStartAdvertised(mode, name)) == 1; got != on {
			t.Fatalf("mode %d advertised = %v", mode, got)
		}
		if got := runStartCommits(mode, name, []string{name}); got != on {
			t.Fatalf("mode %d commits when negotiated = %v", mode, got)
		}
		if runStartCommits(mode, name, []string{"something_else"}) {
			t.Fatalf("mode %d commits against a runtime that doesn't know it", mode)
		}
	}
}

// runStartHarness runs a pull worker against an engine that hands out jobs in
// turn, and keeps what happened in order.
type runStartHarness struct {
	server *testEngine
	mu     sync.Mutex
	log    []string
	starts []*pb.Record
}

func (h *runStartHarness) note(entry string) {
	h.mu.Lock()
	h.log = append(h.log, entry)
	h.mu.Unlock()
}

func (h *runStartHarness) entries() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.log...)
}

func runStartJob(lease string, attempt int32, metadata map[string]string) *pb.JobAssignment {
	merged := map[string]string{"assignment_commit_offset": "42"}
	for key, value := range metadata {
		merged[key] = value
	}
	return &pb.JobAssignment{
		JobId:            "0123456789",
		RunId:            "0123456789",
		ComponentType:    pb.ComponentType_COMPONENT_TYPE_WORKFLOW,
		ComponentName:    "flow",
		InputData:        []byte(`{}`),
		LeaseId:          lease,
		LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
		Attempt:          attempt,
		Metadata:         merged,
	}
}

// startRunStartWorker answers each run.started with answer, which gets the
// number of the try. Nil accepts them all.
func startRunStartWorker(t *testing.T, caps []string, answer func(context.Context, int) error, jobs ...*pb.JobAssignment) *runStartHarness {
	t.Helper()
	// Without a collector to send to, telemetry holds up each worker's stop.
	t.Setenv("OTEL_SDK_DISABLED", "true")
	h := &runStartHarness{}
	h.server = &testEngine{
		jobs:         jobs,
		jobPolled:    true,
		protocolCaps: caps,
		registered:   make(chan *pb.RegisterWorkerSessionRequest, 4),
		completed:    make(chan *pb.CompleteJobRequest, 8),
		capacity:     make(chan *pb.ReportWorkerCapacityRequest, 64),
	}
	h.server.appendBatch = func(ctx context.Context, req *pb.AppendBatchRequest) error {
		for _, record := range req.GetRecords() {
			if record.GetEventType() != "run.started" {
				continue
			}
			h.mu.Lock()
			h.starts = append(h.starts, record)
			try := len(h.starts)
			h.mu.Unlock()
			if answer != nil {
				if err := answer(ctx, try); err != nil {
					return err
				}
			}
			h.note("start " + record.GetMetadata()["lease_id"])
		}
		return nil
	}
	listener := newTestEngineListener(t, h.server)
	worker := NewWorker("svc",
		WithWorkerID("worker-1"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithWorkerMode(WorkerModePull),
		WithMaxConcurrency(1),
		WithCoordinatorEndpoint("http://bufnet"),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	if err := RegisterWorkflow(worker, "flow", func(ctx *Context, _ map[string]any) (string, error) {
		h.note("run " + ctx.invocation.LeaseID)
		return "done", nil
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("worker run: %v", err)
		}
	})
	return h
}

func (h *runStartHarness) completion(t *testing.T) *pb.CompleteJobRequest {
	t.Helper()
	select {
	case completion := <-h.server.completed:
		return completion
	case <-time.After(5 * time.Second):
		t.Fatalf("no completion; log = %v", h.entries())
		return nil
	}
}

func recordTypes(records []*pb.Record) []string {
	var types []string
	for _, record := range records {
		types = append(types, record.GetEventType())
	}
	return types
}

func TestRunStartCommitsBeforeUserCode(t *testing.T) {
	t.Setenv(envRunStartedOnReceipt, "enabled")
	entered, release := make(chan struct{}), make(chan struct{})
	h := startRunStartWorker(t, []string{pullCompletionLifecycleV1Capability}, func(context.Context, int) error {
		close(entered)
		<-release
		return nil
	}, runStartJob("lease-1", 2, nil))
	<-entered
	time.Sleep(50 * time.Millisecond)
	if got := h.entries(); len(got) != 0 {
		t.Fatalf("user code ran before the commit: %v", got)
	}
	close(release)
	completion := h.completion(t)
	if got := h.entries(); !reflect.DeepEqual(got, []string{"start lease-1", "run lease-1"}) {
		t.Fatalf("order = %v", got)
	}
	if got := recordTypes(completion.GetLifecycleRecords()); !reflect.DeepEqual(got, []string{"workflow.started", "workflow.completed"}) {
		t.Fatalf("CompleteJob carried %v", got)
	}
	start := h.starts[0]
	if start.GetCorrelationId() != "01234567" || completion.GetLifecycleRecords()[0].GetParentEventId() != "01234567" {
		t.Fatalf("the workflow doesn't follow from the start: %v", start)
	}
	for key, want := range map[string]string{
		"dispatch_mode": "pull", "worker_id": "worker-1", "worker_session_id": "session-1",
		"lease_id": "lease-1", "lease_attempt": "2", "assignment_commit_offset": "42",
	} {
		if got := start.GetMetadata()[key]; got != want {
			t.Fatalf("start metadata %s = %q, want %q", key, got, want)
		}
	}
}

func TestEveryAttemptCommitsOneRunStart(t *testing.T) {
	t.Setenv(envRunStartedOnReceipt, "enabled")
	resume := map[string]string{
		"pause_reason": "user_input_required", "user_response": "yes", "workflow_correlation_id": "wf-1",
	}
	for name, caps := range map[string][]string{
		"bundled":     {pullCompletionLifecycleV1Capability},
		"not bundled": nil,
	} {
		t.Run(name, func(t *testing.T) {
			h := startRunStartWorker(t, caps, nil,
				runStartJob("first", 0, nil), runStartJob("resumed", 0, resume), runStartJob("retried", 1, nil))
			for range 3 {
				if got := recordTypes(h.completion(t).GetLifecycleRecords()); stringSliceContains(got, "run.started") {
					t.Fatalf("CompleteJob carried a second start: %v", got)
				}
			}
			want := []string{"start first", "run first", "start resumed", "run resumed", "start retried", "run retried"}
			if got := h.entries(); !reflect.DeepEqual(got, want) {
				t.Fatalf("order = %v, want %v", got, want)
			}
		})
	}
}

func TestRefusedRunStartRunsNothingAndKeepsTheSlot(t *testing.T) {
	t.Setenv(envRunStartedOnReceipt, "enabled")
	h := startRunStartWorker(t, nil, func(_ context.Context, try int) error {
		if try == 1 {
			return status.Error(codes.FailedPrecondition, "worker lifecycle mutation rejected: lease_expired")
		}
		return nil
	}, runStartJob("lost", 0, nil), runStartJob("next", 1, nil))
	if got := h.completion(t).GetLeaseId(); got != "next" {
		t.Fatalf("completed lease %q", got)
	}
	if got := h.entries(); !reflect.DeepEqual(got, []string{"start next", "run next"}) {
		t.Fatalf("order = %v", got)
	}
}

func TestRunStartIsResentUnchangedUntilAnswered(t *testing.T) {
	t.Setenv(envRunStartedOnReceipt, "enabled")
	answers := []error{
		status.Error(codes.Unavailable, "worker assignment is not yet committed"),
		status.Error(codes.Internal, "overloaded"),
		status.Error(codes.Canceled, "upstream timed out"),
		status.Error(codes.FailedPrecondition, "not partition owner"),
	}
	h := startRunStartWorker(t, nil, func(_ context.Context, try int) error {
		if try <= len(answers) {
			return answers[try-1]
		}
		return nil
	}, runStartJob("lease-1", 0, nil))
	h.completion(t)
	if got := h.entries(); !reflect.DeepEqual(got, []string{"start lease-1", "run lease-1"}) {
		t.Fatalf("order = %v", got)
	}
	if len(h.starts) != len(answers)+1 {
		t.Fatalf("sent %d starts", len(h.starts))
	}
	for _, start := range h.starts {
		if !proto.Equal(start, h.starts[0]) {
			t.Fatalf("a resend changed the record: %v then %v", h.starts[0], start)
		}
	}
}

func TestRunStartFallsBackOnAnOlderRuntime(t *testing.T) {
	t.Setenv(envRunStartedOnReceipt, "enabled")
	for _, code := range []codes.Code{codes.Unimplemented, codes.InvalidArgument, codes.OutOfRange} {
		t.Run(code.String(), func(t *testing.T) {
			h := startRunStartWorker(t, []string{pullCompletionLifecycleV1Capability}, func(context.Context, int) error {
				return status.Error(code, "no")
			}, runStartJob("lease-1", 0, nil))
			want := []string{"run.started", "workflow.started", "workflow.completed"}
			if got := recordTypes(h.completion(t).GetLifecycleRecords()); !reflect.DeepEqual(got, want) {
				t.Fatalf("CompleteJob carried %v", got)
			}
			if got := h.entries(); !reflect.DeepEqual(got, []string{"run lease-1"}) {
				t.Fatalf("order = %v", got)
			}
		})
	}
}

func TestRunStartIsOffByDefault(t *testing.T) {
	h := startRunStartWorker(t, []string{pullCompletionLifecycleV1Capability}, nil, runStartJob("lease-1", 0, nil))
	want := []string{"run.started", "workflow.started", "workflow.completed"}
	if got := recordTypes(h.completion(t).GetLifecycleRecords()); !reflect.DeepEqual(got, want) {
		t.Fatalf("CompleteJob carried %v", got)
	}
	if len(h.starts) != 0 {
		t.Fatalf("sent %d starts", len(h.starts))
	}
}

// appendOnlyClient answers AppendBatch and nothing else.
type appendOnlyClient struct {
	pb.EngineServiceClient
	appendBatch func(context.Context, *pb.Record) error
}

func (c *appendOnlyClient) AppendBatch(ctx context.Context, req *pb.AppendBatchRequest, _ ...grpc.CallOption) (*pb.AppendBatchResponse, error) {
	if err := c.appendBatch(ctx, req.GetRecords()[0]); err != nil {
		return nil, err
	}
	return &pb.AppendBatchResponse{Offsets: []uint64{1}, WrittenCount: 1}, nil
}

func commitOneRunStart(ctx context.Context, session *pullSession, lease time.Duration, answer func(context.Context, *pb.Record) error) runStartOutcome {
	worker := NewWorker("svc", WithWorkerID("worker-1"), WithProjectID("proj-1"))
	return worker.commitRunStart(ctx, &appendOnlyClient{appendBatch: answer}, session,
		Invocation{RunID: "0123456789", ComponentName: "flow", LeaseID: "lease-1"}, time.Now().Add(lease))
}

func TestRunStartGivesUpWhenItsLeaseEnds(t *testing.T) {
	for name, answer := range map[string]func(context.Context, *pb.Record) error{
		"unavailable": func(context.Context, *pb.Record) error { return status.Error(codes.Unavailable, "down") },
		"silent": func(ctx context.Context, _ *pb.Record) error {
			<-ctx.Done()
			return status.FromContextError(ctx.Err()).Err()
		},
	} {
		t.Run(name, func(t *testing.T) {
			began := time.Now()
			got := commitOneRunStart(context.Background(), newPullSession("session-1", nil), 200*time.Millisecond, answer)
			if got != runStartNotOurs {
				t.Fatalf("outcome = %v", got)
			}
			if took := time.Since(began); took < 150*time.Millisecond || took > 2*time.Second {
				t.Fatalf("gave up after %v", took)
			}
		})
	}
}

func TestRunStartOfACancelledRunDoesNotRun(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	got := commitOneRunStart(ctx, newPullSession("session-1", nil), time.Minute, func(context.Context, *pb.Record) error {
		cancel()
		return nil
	})
	if got != runStartNotOurs {
		t.Fatalf("outcome = %v", got)
	}
}

func TestRunStartFollowsAReplacedSession(t *testing.T) {
	register := func(context.Context) (*pb.RegisterWorkerSessionResponse, error) {
		return &pb.RegisterWorkerSessionResponse{WorkerSessionId: "session-2"}, nil
	}
	t.Run("expired", func(t *testing.T) {
		var sent []string
		got := commitOneRunStart(context.Background(), newPullSession("session-1", register), time.Minute, func(_ context.Context, record *pb.Record) error {
			sent = append(sent, record.GetMetadata()["worker_session_id"])
			if len(sent) == 1 {
				return status.Error(codes.PermissionDenied, "worker session is not active")
			}
			return nil
		})
		if got != runStartCommitted || !reflect.DeepEqual(sent, []string{"session-1", "session-2"}) {
			t.Fatalf("outcome = %v, sessions = %v", got, sent)
		}
	})
	t.Run("replaced by another job", func(t *testing.T) {
		var sent []string
		session := newPullSession("session-1", register)
		got := commitOneRunStart(context.Background(), session, time.Minute, func(ctx context.Context, record *pb.Record) error {
			sent = append(sent, record.GetMetadata()["worker_session_id"])
			_ = session.refresh(ctx, "session-1")
			return status.Error(codes.FailedPrecondition, "worker lifecycle mutation rejected: authority_stale")
		})
		if got != runStartNotOurs || !reflect.DeepEqual(sent, []string{"session-1", "session-2"}) {
			t.Fatalf("outcome = %v, sessions = %v", got, sent)
		}
	})
}
