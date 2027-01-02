package agnt5

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestRunStartNegotiation(t *testing.T) {
	const name = "run_started_on_receipt_v1"
	for value, on := range map[string]bool{
		"": true, "enabled": true, "true": true, "DISABLED": false, " Disabled ": false,
	} {
		t.Setenv(envRunStartedOnReceipt, value)
		if got := runStartCommits([]string{name}); got != on {
			t.Errorf("%q commits when negotiated = %v", value, got)
		}
		if runStartCommits([]string{"something_else"}) {
			t.Errorf("%q commits against a runtime that doesn't know it", value)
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
	// running is closed when a job with "until_cancelled" in its input runs.
	running chan struct{}
	// cancel tells the worker to stop. stop also waits for it.
	cancel func()
	stop   func()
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
// number of the try. Nil accepts them all. The runtime offers
// runStartedOnReceiptCapability besides caps.
func startRunStartWorker(t *testing.T, caps []string, answer func(context.Context, int) error, jobs ...*pb.JobAssignment) *runStartHarness {
	t.Helper()
	return startRunStartWorkerWith(t, caps, answer, nil, jobs...)
}

func startRunStartWorkerWith(t *testing.T, caps []string, answer func(context.Context, int) error, setUp func(*testEngine), jobs ...*pb.JobAssignment) *runStartHarness {
	t.Helper()
	// Without a collector to send to, telemetry holds up each worker's stop.
	t.Setenv("OTEL_SDK_DISABLED", "true")
	h := &runStartHarness{running: make(chan struct{})}
	h.server = &testEngine{
		jobs:         jobs,
		jobPolled:    true,
		protocolCaps: append([]string{runStartedOnReceiptCapability}, caps...),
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
	if setUp != nil {
		setUp(h.server)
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
	if err := RegisterWorkflow(worker, "flow", func(ctx *Context, input map[string]any) (string, error) {
		h.note("run " + ctx.invocation.LeaseID)
		if input["until_cancelled"] == true {
			close(h.running)
			<-ctx.Done()
		}
		return "done", nil
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	h.cancel = cancel
	h.stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("worker run: %v", err)
		}
	})
	t.Cleanup(h.stop)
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
	answers := []error{
		status.Error(codes.Unavailable, "worker assignment is not yet committed"),
		status.Error(codes.Internal, "overloaded"),
		status.Error(codes.Canceled, "upstream timed out"),
		status.Error(codes.FailedPrecondition, "not partition owner"),
		// What the runtime answers while a partition changes leader.
		status.Error(codes.FailedPrecondition, "segment sealed"),
		status.Error(codes.Internal, "storage error: lease authority has an uncommitted journal transition"),
		status.Error(codes.ResourceExhausted, "write quorum unavailable before local append: 0/1 healthy peer connections"),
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

// The runtime has the last word: a session it didn't offer this to, or a worker
// that switched it off, sends exactly what a worker without it sends.
func TestRunStartNeedsTheRuntimesOffer(t *testing.T) {
	for _, tc := range []struct {
		name, env       string
		offers, commits bool
	}{
		{name: "offered", offers: true, commits: true},
		{name: "not offered"},
		{name: "not offered and enabled", env: "enabled"},
		{name: "offered and disabled", env: "disabled", offers: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(envRunStartedOnReceipt, tc.env)
			h := startRunStartWorkerWith(t, nil, nil, func(server *testEngine) {
				server.protocolCaps = []string{pullCompletionLifecycleV1Capability}
				if tc.offers {
					server.protocolCaps = append(server.protocolCaps, "run_started_on_receipt_v1")
				}
			}, runStartJob("lease-1", 0, nil))
			registered := <-h.server.registered
			if got := stringSliceContains(registered.GetSupportedProtocolCapabilities(), "run_started_on_receipt_v1"); got != (tc.env != "disabled") {
				t.Fatalf("the worker offers it = %v", got)
			}
			if stringSliceContains(registered.GetRequiredProtocolCapabilities(), "run_started_on_receipt_v1") {
				t.Fatal("the worker refuses a runtime without it")
			}
			records, order := []string{"run.started", "workflow.started", "workflow.completed"}, []string{"run lease-1"}
			if tc.commits {
				records, order = records[1:], []string{"start lease-1", "run lease-1"}
			}
			if got := recordTypes(h.completion(t).GetLifecycleRecords()); !reflect.DeepEqual(got, records) {
				t.Fatalf("CompleteJob carried %v, want %v", got, records)
			}
			if got := h.entries(); !reflect.DeepEqual(got, order) {
				t.Fatalf("order = %v, want %v", got, order)
			}
		})
	}
}

// holdRunStarts answers no start until the test ends or its caller gives up.
func holdRunStarts(entered chan<- struct{}) func(context.Context, int) error {
	return func(ctx context.Context, _ int) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return status.FromContextError(ctx.Err()).Err()
	}
}

func TestRunStartOfAnEndedRunRunsNothing(t *testing.T) {
	h := startRunStartWorkerWith(t, nil, nil, func(server *testEngine) {
		server.runEnded = true
		server.polled = make(chan *pb.PollJobRequest, 16)
	}, runStartJob("lease-1", 0, nil))
	// The slot polls again once it has dropped the job.
	<-h.server.polled
	<-h.server.polled
	if got := h.entries(); !reflect.DeepEqual(got, []string{"start lease-1"}) {
		t.Fatalf("order = %v", got)
	}
	if len(h.server.completed) != 0 {
		t.Fatal("completed a run that had ended")
	}
}

// The worker forgets a dropped job, and stops renewing its lease.
func TestDroppedRunStartLeavesNothingBehind(t *testing.T) {
	held := new(sync.Map)
	count := func() (jobs int) {
		held.Range(func(any, any) bool { jobs++; return true })
		return jobs
	}
	script := &runStartScript{ended: true}
	script.answer = func(context.Context, int) error {
		if count() != 1 {
			t.Error("a cancel could not reach the waiting job")
		}
		return nil
	}
	var renewals atomic.Int32
	script.renew = func() *pb.RenewJobLeaseResponse {
		renewals.Add(1)
		return &pb.RenewJobLeaseResponse{Renewed: true, LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli()}
	}
	worker := NewWorker("svc", WithWorkerID("worker-1"), WithProjectID("proj-1"))
	session := newPullSession("session-1", nil)
	session.adopt(&pb.RegisterWorkerSessionResponse{
		WorkerSessionId: "session-1", SupportedProtocolCapabilities: []string{runStartedOnReceiptCapability},
	})
	// Renewals come every 100 ms.
	err := worker.executePolledJob(context.Background(), script, session, "session-1", 200, runStartJob("lease-1", 0, nil), held)
	if err != nil || len(script.sent) != 1 {
		t.Fatalf("err = %v after %d starts", err, len(script.sent))
	}
	if count() != 0 {
		t.Fatal("the worker still counts the job as held")
	}
	before := renewals.Load()
	time.Sleep(300 * time.Millisecond)
	if after := renewals.Load(); after != before {
		t.Fatalf("renewed the lease of a dropped job %d times", after-before)
	}
}

// A run cancelled while its start waits stops at once.
func TestCancelReachesAWaitingRunStart(t *testing.T) {
	t.Setenv(envClaimTimeoutMS, "400")
	entered := make(chan struct{}, 1)
	job := runStartJob("lease-1", 0, nil)
	h := startRunStartWorkerWith(t, nil, holdRunStarts(entered), func(server *testEngine) {
		server.polled = make(chan *pb.PollJobRequest, 16)
		server.renewed = make(chan *pb.RenewJobLeaseRequest, 64)
		server.renewResults = []*pb.RenewJobLeaseResponse{{
			Outcome: pb.LeaseRenewalOutcome_LEASE_RENEWAL_OUTCOME_TERMINAL,
		}}
	}, job)
	<-entered
	<-h.server.polled
	select {
	case <-h.server.polled:
	case <-time.After(5 * time.Second):
		t.Fatal("the slot never came back")
	}
	if got := h.entries(); len(got) != 0 {
		t.Fatalf("order = %v", got)
	}
	time.Sleep(600 * time.Millisecond)
	if got := len(h.server.renewed); got != 1 {
		t.Fatalf("%d renewals, want only the one that said the run was over", got)
	}
}

func TestRunStartLeaseIsRenewedWhileItWaits(t *testing.T) {
	t.Setenv(envClaimTimeoutMS, "400")
	job := runStartJob("lease-1", 0, nil)
	job.LeaseExpiresAtMs = time.Now().Add(400 * time.Millisecond).UnixMilli()
	h := startRunStartWorker(t, nil, func(ctx context.Context, _ int) error {
		// Well past the expiry the job came with.
		return sleepContext(ctx, time.Until(time.UnixMilli(job.GetLeaseExpiresAtMs()))+400*time.Millisecond)
	}, job)
	h.completion(t)
	// The try that was under way when the first lease ran out gave up with it.
	if got := h.entries(); got[len(got)-1] != "run lease-1" {
		t.Fatalf("order = %v", got)
	}
}

// The worker stops while the first try is under way, which then gets answer.
func stopDuringRunStart(t *testing.T, answer error) *runStartHarness {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	h := startRunStartWorker(t, nil, func(_ context.Context, try int) error {
		if try > 1 {
			return nil
		}
		close(entered)
		<-release
		return answer
	}, runStartJob("lease-1", 0, nil))
	<-entered
	h.cancel()
	close(release)
	h.stop()
	return h
}

func TestStoppingWorkerRunsAJobWhoseStartWasUnderWay(t *testing.T) {
	for name, answer := range map[string]error{
		"committed": nil,
		// Can follow a write, so the worker asks again.
		"no answer": status.Error(codes.Unavailable, "transport is closing"),
	} {
		t.Run(name, func(t *testing.T) {
			h := stopDuringRunStart(t, answer)
			if got := h.entries(); !reflect.DeepEqual(got, []string{"start lease-1", "run lease-1"}) {
				t.Fatalf("order = %v", got)
			}
			if len(h.server.completed) != 1 {
				t.Fatalf("%d completions", len(h.server.completed))
			}
			if completion := <-h.server.completed; !completion.GetSuccess() {
				t.Fatalf("the run failed: %s", completion.GetErrorMessage())
			}
		})
	}
}

func TestStoppingWorkerDropsAJobWhoseStartWasRefused(t *testing.T) {
	h := stopDuringRunStart(t, status.Error(codes.ResourceExhausted, "slow down"))
	if got := h.entries(); len(got) != 0 || len(h.starts) != 1 {
		t.Fatalf("order = %v after %d starts", got, len(h.starts))
	}
	if len(h.server.completed) != 0 {
		t.Fatal("completed a run that never started")
	}
}

// A stop still cancels a job that was running by then, at once.
func TestStoppingWorkerCancelsARunningJob(t *testing.T) {
	job := runStartJob("lease-1", 0, nil)
	job.InputData = []byte(`{"until_cancelled":true}`)
	h := startRunStartWorker(t, nil, nil, job)
	<-h.running
	stopped := make(chan struct{})
	go func() { defer close(stopped); h.stop() }()
	select {
	case <-stopped:
	case <-time.After(runStartDrainTimeout / 2):
		t.Fatal("the job outlived the worker")
	}
}

// A job whose start is settled ends with the worker, as it does without this.
// One whose start isn't goes on, but not without end.
func TestOutliveStopIsBoundedAndEndsOnceTheRunStarted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		worker, stop := context.WithCancel(context.Background())
		waiting, startWaiting, releaseWaiting := outliveStop(worker)
		defer releaseWaiting()
		running, startRunning, releaseRunning := outliveStop(worker)
		defer releaseRunning()
		startRunning()
		stop()
		synctest.Wait()
		if running.Err() == nil {
			t.Fatal("a running job outlived the worker")
		}
		startWaiting()
		time.Sleep(25*time.Second - time.Nanosecond)
		synctest.Wait()
		if waiting.Err() != nil {
			t.Fatal("the drain was cut short")
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if waiting.Err() == nil || runStartEndedReason(waiting) != runStartReasonStopping {
			t.Fatalf("after the drain: %v, %v", waiting.Err(), context.Cause(waiting))
		}
	})
}

// Without this the run would be handed out and dropped on every attempt, with
// its reason only in worker logs.
func TestRefusedRunStartFailsTheRunWithTheReason(t *testing.T) {
	h := startRunStartWorker(t, nil, func(context.Context, int) error {
		return status.Error(codes.InvalidArgument, "the record is too large")
	}, runStartJob("lease-1", 0, nil))
	completion := h.completion(t)
	if got := h.entries(); len(got) != 0 {
		t.Fatalf("order = %v", got)
	}
	if completion.GetSuccess() || completion.GetLeaseId() != "lease-1" || completion.GetErrorCode() != "RUN_START_REFUSED" ||
		!strings.Contains(completion.GetErrorMessage(), "the record is too large") ||
		completion.GetMetadata()["workerless_retryable"] != "false" || len(completion.GetLifecycleRecords()) != 0 {
		t.Fatalf("completion = %v", completion)
	}
}

// The error of one job's report would end the worker session, and the worker's
// other jobs with it.
func TestRefusedRunStartWhoseFailureIsNotTakenKeepsTheWorker(t *testing.T) {
	h := startRunStartWorkerWith(t, nil, func(_ context.Context, try int) error {
		if try == 1 {
			return status.Error(codes.InvalidArgument, "the record is too large")
		}
		return nil
	}, func(server *testEngine) {
		server.completeErrs = []error{status.Error(codes.InvalidArgument, "no")}
	}, runStartJob("refused", 0, nil), runStartJob("next", 1, nil))
	if got := h.completion(t); got.GetLeaseId() != "refused" || got.GetErrorCode() != "RUN_START_REFUSED" {
		t.Fatalf("completion = %v", got)
	}
	if got := h.completion(t); got.GetLeaseId() != "next" || !got.GetSuccess() {
		t.Fatalf("completion = %v", got)
	}
	if got := len(h.server.registered); got != 1 {
		t.Fatalf("the worker registered %d times", got)
	}
}

// A runtime without the capability gets the bytes it got before.
func TestRunStartedOutsideAReceiptIsEncodedAsBefore(t *testing.T) {
	event := NewWorker("svc").runStartedEvent(Invocation{Input: []byte(`{"body":"<p>&"}`)}, nil, "run", 1)
	if !bytes.Contains(event.Data, []byte(`\u003cp\u003e\u0026`)) {
		t.Fatalf("data = %s", event.Data)
	}
}

// runStartScript answers the starts of one job.
type runStartScript struct {
	pb.EngineServiceClient
	answer func(ctx context.Context, try int) error
	ended  bool
	sent   []*pb.Record
	renew  func() *pb.RenewJobLeaseResponse
	renews int
}

func (c *runStartScript) AppendBatch(ctx context.Context, req *pb.AppendBatchRequest, _ ...grpc.CallOption) (*pb.AppendBatchResponse, error) {
	c.sent = append(c.sent, proto.Clone(req.GetRecords()[0]).(*pb.Record))
	if c.answer != nil {
		if err := c.answer(ctx, len(c.sent)); err != nil {
			return nil, err
		}
	}
	if c.ended {
		return &pb.AppendBatchResponse{Offsets: []uint64{1}}, nil
	}
	return &pb.AppendBatchResponse{Offsets: []uint64{1}, WrittenCount: 1}, nil
}

func (c *runStartScript) RenewJobLease(context.Context, *pb.RenewJobLeaseRequest, ...grpc.CallOption) (*pb.RenewJobLeaseResponse, error) {
	c.renews++
	return c.renew(), nil
}

func (c *runStartScript) sessions() []string {
	var sessions []string
	for _, record := range c.sent {
		sessions = append(sessions, record.GetMetadata()["worker_session_id"])
	}
	return sessions
}

// commitOne sends the start of a job granted to session-1. It returns what
// became of it and what was logged.
func (c *runStartScript) commitOne(t *testing.T, ctx context.Context, wait runStartWait) (runStartOutcome, string) {
	t.Helper()
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	defer slog.SetDefault(previous)
	wait.grantedSession = "session-1"
	if wait.session == nil {
		wait.session = newPullSession("session-1", nil)
	}
	if wait.lease == nil {
		wait.lease = runStartLeaseOf(time.Minute)
	}
	worker := NewWorker("svc", WithWorkerID("worker-1"), WithProjectID("proj-1"))
	outcome, _ := worker.commitRunStart(ctx, c, Invocation{RunID: "0123456789", ComponentName: "flow", LeaseID: "lease-1", Attempt: 3}, wait)
	dropped := 0
	if outcome == runStartDropped {
		dropped = 1
	}
	if got := strings.Count(logged.String(), "dropping a job"); got != dropped {
		t.Fatalf("%d lines say the job was dropped, want %d: %s", got, dropped, logged.String())
	}
	return outcome, logged.String()
}

func runStartLeaseOf(d time.Duration) *startLease {
	return newStartLease(&pb.JobAssignment{LeaseExpiresAtMs: time.Now().Add(d).UnixMilli()}, 0)
}

func runStartRefusal(code codes.Code, message string) func(context.Context, int) error {
	return func(context.Context, int) error { return status.Error(code, message) }
}

const staleRunStart = "worker lifecycle mutation rejected: authority_stale"

func TestDroppedRunStartSaysWhyOnce(t *testing.T) {
	script := &runStartScript{answer: func(_ context.Context, try int) error {
		if try <= 3 {
			return status.Error(codes.Unavailable, "no leader")
		}
		return status.Error(codes.PermissionDenied, "token is not valid for this project")
	}}
	outcome, logged := script.commitOne(t, context.Background(), runStartWait{session: newPullSession("session-1", func(context.Context) (*pb.RegisterWorkerSessionResponse, error) {
		t.Error("asked for a new session")
		return nil, errors.New("no")
	})})
	// It stops at the refusal, which no later try would get past.
	if outcome != runStartDropped || len(script.sent) != 4 {
		t.Fatalf("outcome = %v after %d tries", outcome, len(script.sent))
	}
	if got := strings.Count(logged, "was not committed; retrying"); got != 1 {
		t.Fatalf("%d retry warnings: %s", got, logged)
	}
	for _, want := range []string{
		"run_id=0123456789", "lease_id=lease-1", "attempt=3", "reason=not_permitted", "token is not valid for this project",
	} {
		if !strings.Contains(logged, want) {
			t.Fatalf("%q missing: %s", want, logged)
		}
	}
}

func TestRunStartIsDroppedAsItsLeaseEnds(t *testing.T) {
	for name, answer := range map[string]func(context.Context, int) error{
		"unavailable": runStartRefusal(codes.Unavailable, "down"),
		"silent":      holdRunStarts(nil),
	} {
		t.Run(name, func(t *testing.T) {
			script := &runStartScript{answer: answer}
			began := time.Now()
			outcome, logged := script.commitOne(t, context.Background(), runStartWait{lease: runStartLeaseOf(300 * time.Millisecond)})
			if outcome != runStartDropped || !strings.Contains(logged, "reason=lease_ended") {
				t.Fatalf("outcome = %v: %s", outcome, logged)
			}
			if took := time.Since(began); took < 290*time.Millisecond || took > time.Second {
				t.Fatalf("dropped after %v", took)
			}
		})
	}
}

func TestRunStartTryIsGivenFiveSeconds(t *testing.T) {
	var given time.Duration
	script := &runStartScript{answer: func(ctx context.Context, _ int) error {
		deadline, _ := ctx.Deadline()
		given = time.Until(deadline)
		return nil
	}}
	script.commitOne(t, context.Background(), runStartWait{})
	if given < 4*time.Second || given > 5*time.Second {
		t.Fatalf("a try had %v", given)
	}
}

func TestRenewedLeaseLengthensTheRunStartWaitAndThenRunsOut(t *testing.T) {
	expires := time.Now().Add(time.Hour).Truncate(time.Millisecond)
	script := &runStartScript{renew: func() *pb.RenewJobLeaseResponse {
		return &pb.RenewJobLeaseResponse{Renewed: true, LeaseExpiresAtMs: expires.UnixMilli()}
	}}
	lease := runStartLeaseOf(time.Minute)
	client := startLeaseClient{script, lease}
	if _, err := client.RenewJobLease(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if !lease.endsAt().Equal(expires) {
		t.Fatalf("the wait ends at %v, want %v", lease.endsAt(), expires)
	}
	// A minute on, the worker stops extending a lease it can't use.
	if bound := time.Until(lease.renewsUntil); bound < 59*time.Second || bound > time.Minute {
		t.Fatalf("renews for %v", bound)
	}
	lease.renewsUntil = time.Now()
	if _, err := client.RenewJobLease(context.Background(), nil); err == nil || script.renews != 1 {
		t.Fatalf("err = %v after %d renewals", err, script.renews)
	}
	// Once the run executes, it is renewed for as long as it does.
	lease.started()
	if _, err := client.RenewJobLease(context.Background(), nil); err != nil || script.renews != 2 {
		t.Fatalf("err = %v after %d renewals", err, script.renews)
	}
}

func TestCommittedRunStartKeepsItsLeaseRenewed(t *testing.T) {
	lease := runStartLeaseOf(time.Minute)
	if outcome, _ := (&runStartScript{}).commitOne(t, context.Background(), runStartWait{lease: lease}); outcome != runStartCommitted {
		t.Fatalf("outcome = %v", outcome)
	}
	if !lease.renewsUntil.IsZero() {
		t.Fatal("the running job's lease would stop being renewed")
	}
}

func TestRunStartEndsWithACancel(t *testing.T) {
	for _, stops := range []bool{false, true} {
		// The answer arrives, but the run may no longer start.
		ctx, cancel := context.WithCancel(context.Background())
		stopping := make(chan struct{})
		script := &runStartScript{answer: func(context.Context, int) error {
			if stops {
				close(stopping)
			}
			cancel()
			return nil
		}}
		outcome, logged := script.commitOne(t, ctx, runStartWait{stopping: stopping})
		if outcome != runStartDropped || !strings.Contains(logged, "reason="+runStartReasonRevoked) {
			t.Fatalf("outcome = %v: %s", outcome, logged)
		}
	}
}

// A stop drops a start only when it can't be on the journal.
func TestRunStartWhileTheWorkerStops(t *testing.T) {
	var (
		unsaid   = status.Error(codes.Unavailable, "no leader")
		timedOut = status.Error(codes.DeadlineExceeded, "no answer")
		slowDown = status.Error(codes.ResourceExhausted, "slow down")
		expired  = status.Error(codes.PermissionDenied, "worker session is not active")
		token    = status.Error(codes.Unauthenticated, "workload token has expired")
	)
	for _, tc := range []struct {
		name     string
		refusals []error
		// stopped is the try during which the worker stops, or 0 for before.
		stopped int
		want    runStartOutcome
		tries   int
	}{
		{name: "committed", stopped: 1, want: runStartCommitted, tries: 1},
		{name: "unavailable", refusals: []error{unsaid}, stopped: 1, want: runStartCommitted, tries: 2},
		// An earlier try within the call may have been written.
		{name: "sealed segment", refusals: []error{status.Error(codes.FailedPrecondition, "segment sealed")}, stopped: 1, want: runStartCommitted, tries: 2},
		{name: "no answer", refusals: []error{timedOut}, stopped: 1, want: runStartCommitted, tries: 2},
		{name: "refused after no answer", refusals: []error{timedOut, slowDown}, stopped: 1, want: runStartCommitted, tries: 3},
		{name: "overloaded", refusals: []error{slowDown}, stopped: 1, want: runStartDropped, tries: 1},
		{name: "expired token", refusals: []error{token}, stopped: 1, want: runStartDropped, tries: 1},
		{name: "expired session", refusals: []error{expired}, stopped: 1, want: runStartDropped, tries: 1},
		{name: "never sent", stopped: 0, want: runStartDropped, tries: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stopping := make(chan struct{})
			if tc.stopped == 0 {
				close(stopping)
			}
			script := &runStartScript{answer: func(_ context.Context, try int) error {
				if try == tc.stopped {
					close(stopping)
				}
				if try <= len(tc.refusals) {
					return tc.refusals[try-1]
				}
				return nil
			}}
			session := newPullSession("session-1", func(context.Context) (*pb.RegisterWorkerSessionResponse, error) {
				t.Error("a stopping worker asked for a new session")
				return nil, errors.New("no")
			})
			outcome, logged := script.commitOne(t, context.Background(), runStartWait{stopping: stopping, session: session})
			if outcome != tc.want || len(script.sent) != tc.tries {
				t.Fatalf("outcome = %v after %d tries: %s", outcome, len(script.sent), logged)
			}
			if outcome == runStartDropped && !strings.Contains(logged, "reason="+runStartReasonStopping) {
				t.Fatalf("dropped for another reason: %s", logged)
			}
		})
	}
}

func TestRunStartTheRuntimeWillNeverTakeIsSentOnce(t *testing.T) {
	for code, want := range map[codes.Code]runStartOutcome{
		codes.InvalidArgument: runStartRefused,
		codes.OutOfRange:      runStartRefused,
		// Says nothing about the record, so another worker may still start the
		// run.
		codes.Unimplemented: runStartDropped,
	} {
		script := &runStartScript{answer: runStartRefusal(code, "no")}
		if got, logged := script.commitOne(t, context.Background(), runStartWait{}); got != want || len(script.sent) != 1 {
			t.Errorf("%v: outcome = %v after %d tries: %s", code, got, len(script.sent), logged)
		}
	}
	// What gRPC says of a message over its size limit.
	script := &runStartScript{answer: runStartRefusal(codes.ResourceExhausted, "grpc: received message larger than max (5000000 vs. 4194304)")}
	if got, logged := script.commitOne(t, context.Background(), runStartWait{}); got != runStartRefused || len(script.sent) != 1 {
		t.Errorf("too large: outcome = %v after %d tries: %s", got, len(script.sent), logged)
	}
}

func TestRunStartSessions(t *testing.T) {
	registers := func(id string) func(context.Context) (*pb.RegisterWorkerSessionResponse, error) {
		return func(context.Context) (*pb.RegisterWorkerSessionResponse, error) {
			return &pb.RegisterWorkerSessionResponse{WorkerSessionId: id}, nil
		}
	}
	stale := status.Error(codes.FailedPrecondition, staleRunStart)
	expired := status.Error(codes.PermissionDenied, "worker session is not active")
	for _, tc := range []struct {
		name     string
		held     string
		register func(context.Context) (*pb.RegisterWorkerSessionResponse, error)
		refusals []error
		// replacedAt is the try during which another job registers session-3.
		replacedAt int
		want       runStartOutcome
		sessions   []string
	}{
		// The worker registered twice since, and the node that answers may not
		// know the new sessions.
		{name: "the granting session goes first", held: "session-3", want: runStartCommitted, sessions: []string{"session-1"}},
		{name: "a refused session gives way to each newer one", held: "session-2", refusals: []error{stale, stale}, replacedAt: 2,
			want: runStartCommitted, sessions: []string{"session-1", "session-2", "session-3"}},
		{name: "an expired granting session gives way to the current one", held: "session-2", refusals: []error{expired},
			want: runStartCommitted, sessions: []string{"session-1", "session-2"}},
		{name: "an expired session is replaced", held: "session-1", register: registers("session-2"), refusals: []error{expired},
			want: runStartCommitted, sessions: []string{"session-1", "session-2"}},
		{name: "the newest session settles it", held: "session-2", refusals: []error{stale, stale},
			want: runStartDropped, sessions: []string{"session-1", "session-2"}},
		{name: "no newer session to ask under", held: "session-1", register: registers("session-2"), refusals: []error{stale},
			want: runStartDropped, sessions: []string{"session-1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			session := newPullSession(tc.held, tc.register)
			script := &runStartScript{}
			script.answer = func(_ context.Context, try int) error {
				if try == tc.replacedAt {
					session.adopt(&pb.RegisterWorkerSessionResponse{WorkerSessionId: "session-3"})
				}
				if try <= len(tc.refusals) {
					return tc.refusals[try-1]
				}
				return nil
			}
			got, logged := script.commitOne(t, context.Background(), runStartWait{session: session})
			if got != tc.want || !reflect.DeepEqual(script.sessions(), tc.sessions) {
				t.Fatalf("outcome = %v, sessions = %v: %s", got, script.sessions(), logged)
			}
		})
	}
}

func TestRunStartKeepsHTMLInputItsSize(t *testing.T) {
	html := strings.Repeat(`<p class='a'>1 < 2 && 3 > 2</p>`, 10_000)
	input := []byte(`{"pages":[{"body":"` + html + `","<key>":"&"}]}`)
	script := &runStartScript{}
	worker := NewWorker("svc", WithWorkerID("worker-1"), WithProjectID("proj-1"))
	outcome, _ := worker.commitRunStart(context.Background(), script, Invocation{
		RunID: "0123456789", ComponentName: "flow", LeaseID: "lease-1", Input: input,
	}, runStartWait{
		session: newPullSession("session-1", nil), grantedSession: "session-1", lease: runStartLeaseOf(time.Minute),
	})
	if outcome != runStartCommitted || len(script.sent) != 1 {
		t.Fatalf("outcome = %v after %d starts", outcome, len(script.sent))
	}
	data := script.sent[0].GetData()
	if extra := len(data) - len(input); extra > 1024 {
		t.Fatalf("the start is %d bytes larger than its %d byte input", extra, len(input))
	}
	if bytes.HasSuffix(data, []byte("\n")) {
		t.Fatal("the start ends with a newline")
	}
	var sent struct {
		Input any `json:"input_data"`
	}
	var want any
	if err := errors.Join(json.Unmarshal(data, &sent), json.Unmarshal(input, &want)); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(sent.Input, want) {
		t.Fatal("the start carries a different input")
	}
}

func TestRunStartReportsWhyItGotNoNewSession(t *testing.T) {
	script := &runStartScript{answer: runStartRefusal(codes.PermissionDenied, "worker session is not active")}
	_, logged := script.commitOne(t, context.Background(), runStartWait{
		lease: runStartLeaseOf(200 * time.Millisecond),
		session: newPullSession("session-1", func(context.Context) (*pb.RegisterWorkerSessionResponse, error) {
			return nil, errors.New("registration is closed")
		}),
	})
	dropped := logged[strings.Index(logged, "dropping a job"):]
	for _, want := range []string{"worker session is not active", "registration is closed"} {
		if !strings.Contains(dropped, want) {
			t.Fatalf("%q missing: %s", want, dropped)
		}
	}
}
