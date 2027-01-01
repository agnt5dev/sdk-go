package agnt5

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// writesEngineClient answers WriteActivations from a script and records
// every call; the classic activation calls answer as an empty journal would.
type writesEngineClient struct {
	pb.EngineServiceClient

	mu        sync.Mutex
	writes    []*pb.WriteActivationsRequest
	begins    []*pb.BeginActivationRequest
	completes []*pb.CompleteActivationRequest
	fails     []*pb.FailActivationRequest
	// answer returns the response for one call, numbered from 0. Nil
	// answers every write WRITTEN.
	answer func(call int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error)
	// gate, when set, holds the first call until it is closed.
	gate chan struct{}
	// beginAnswer, when set, answers BeginActivation; nil answers EXECUTE.
	beginAnswer func(*pb.BeginActivationRequest) *pb.BeginActivationResponse
}

func (c *writesEngineClient) WriteActivations(_ context.Context, request *pb.WriteActivationsRequest, _ ...grpc.CallOption) (*pb.WriteActivationsResponse, error) {
	c.mu.Lock()
	call := len(c.writes)
	c.writes = append(c.writes, proto.Clone(request).(*pb.WriteActivationsRequest))
	answer := c.answer
	gate := c.gate
	c.mu.Unlock()
	if call == 0 && gate != nil {
		<-gate
	}
	if answer != nil {
		return answer(call, request)
	}
	return writtenResponse(request, pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED), nil
}

func (c *writesEngineClient) BeginActivation(_ context.Context, request *pb.BeginActivationRequest, _ ...grpc.CallOption) (*pb.BeginActivationResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.begins = append(c.begins, request)
	if c.beginAnswer != nil {
		return c.beginAnswer(request), nil
	}
	return &pb.BeginActivationResponse{
		Outcome:      pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE,
		ActivationId: activationID(request.GetProjectId(), request.GetRunId(), request.GetParentActivationId(), request.GetKind(), request.GetStableKey()),
		Attempt:      1,
		FenceToken:   []byte("fence-1"),
	}, nil
}

func (c *writesEngineClient) CompleteActivation(_ context.Context, request *pb.CompleteActivationRequest, _ ...grpc.CallOption) (*pb.CompleteActivationResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.completes = append(c.completes, request)
	return &pb.CompleteActivationResponse{Accepted: true, ActivationId: request.GetActivationId(), Attempt: request.GetAttempt()}, nil
}

func (c *writesEngineClient) FailActivation(_ context.Context, request *pb.FailActivationRequest, _ ...grpc.CallOption) (*pb.FailActivationResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fails = append(c.fails, request)
	return &pb.FailActivationResponse{Accepted: true, ActivationId: request.GetActivationId(), Attempt: request.GetAttempt(), Status: pb.ActivationStatus_ACTIVATION_STATUS_FAILED}, nil
}

func (c *writesEngineClient) counts() (writes, begins, completes int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.writes), len(c.begins), len(c.completes)
}

func writtenResponse(request *pb.WriteActivationsRequest, statusAfter pb.ActivationStatus) *pb.WriteActivationsResponse {
	response := &pb.WriteActivationsResponse{}
	for _, run := range request.GetRuns() {
		results := &pb.RunActivationWriteResults{RunId: run.GetRunId()}
		for _, write := range run.GetWrites() {
			begin := write.GetBegin()
			results.Writes = append(results.Writes, &pb.ActivationWriteResult{
				Outcome:      pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_WRITTEN,
				ActivationId: activationID(run.GetProjectId(), run.GetRunId(), begin.GetParentActivationId(), begin.GetKind(), begin.GetStableKey()),
				Attempt:      write.GetAttempt(),
				Status:       statusAfter,
			})
		}
		response.Runs = append(response.Runs, results)
	}
	return response
}

func newWritesTestContext(client pb.EngineServiceClient, runID string, writesOn bool) *Context {
	return newWritesTestContextOn(newFastWriter(client), runID, writesOn)
}

// newFastWriter is an engine writer whose step writes go again at once.
func newFastWriter(client pb.EngineServiceClient) *engineEventWriter {
	writer := newEngineEventWriter(client)
	writer.writes.resendDelay = func(int) time.Duration { return time.Millisecond }
	return writer
}

// fakeLateBeginClock replaces the late-begin clock with one the test fires.
func fakeLateBeginClock(t *testing.T) (fire func()) {
	t.Helper()
	fired := make(chan time.Time)
	previous := lateBeginTimer
	lateBeginTimer = func() (<-chan time.Time, func() bool) { return fired, func() bool { return true } }
	t.Cleanup(func() { lateBeginTimer = previous })
	var once sync.Once
	return func() { once.Do(func() { close(fired) }) }
}

// captureActivationWritesLog collects step-write log lines for the test.
func captureActivationWritesLog(t *testing.T) func() string {
	t.Helper()
	var buffer bytes.Buffer
	activationWritesLog.Lock()
	previous := activationWritesLog.out
	activationWritesLog.out = &buffer
	activationWritesLog.Unlock()
	t.Cleanup(func() {
		activationWritesLog.Lock()
		activationWritesLog.out = previous
		activationWritesLog.Unlock()
	})
	return func() string {
		activationWritesLog.Lock()
		defer activationWritesLog.Unlock()
		return buffer.String()
	}
}

func newWritesTestContextOn(writer *engineEventWriter, runID string, writesOn bool) *Context {
	return newWritesTestContextIn(context.Background(), writer, runID, writesOn)
}

func newWritesTestContextIn(parent context.Context, writer *engineEventWriter, runID string, writesOn bool) *Context {
	metadata := map[string]string{
		durableActivationV1Capability:       "true",
		activationArtifactSHA256Metadata:    "0lJSBAIElTtKmSY0S/XeONW7020B5x6yW0xopTX5kkg=",
		activationDefinitionVersionMetadata: "v1",
		activationDefinitionConfigMetadata:  `["object",[]]`,
		"worker_session_id":                 "session-1",
	}
	if writesOn {
		metadata[activationWritesV1Capability] = "true"
	}
	return newContext(parent, Invocation{
		ID:            "invocation-" + runID,
		RunID:         runID,
		ComponentName: "workflow",
		ComponentType: ComponentTypeWorkflow,
		LeaseID:       "lease-1",
		Metadata:      metadata,
	}, writer, "project-1")
}

func TestStepWriteRecordsAFreshStepInOneCall(t *testing.T) {
	client := &writesEngineClient{}
	ctx := newWritesTestContext(client, "run-1", true)
	ran := 0
	out, err := Step(ctx, "load", func(*Context) (string, error) {
		ran++
		return "loaded", nil
	})
	if err != nil || out != "loaded" || ran != 1 {
		t.Fatalf("step = %q, %v after %d runs", out, err, ran)
	}
	writes, begins, completes := client.counts()
	if writes != 1 || begins != 0 || completes != 0 {
		t.Fatalf("calls: writes=%d begins=%d completes=%d", writes, begins, completes)
	}
	request := client.writes[0]
	if request.GetWorkerSessionId() != "session-1" || len(request.GetRuns()) != 1 {
		t.Fatalf("request = %v", request)
	}
	run := request.GetRuns()[0]
	if run.GetRunId() != "run-1" || string(run.GetLeaseAuthority()) != "lease-1" || len(run.GetWrites()) != 1 {
		t.Fatalf("run = %v", run)
	}
	write := run.GetWrites()[0]
	if write.GetAttempt() != 1 || write.GetStartedAtMs() == 0 || write.GetBegin().GetKind() != pb.ActivationKind_ACTIVATION_KIND_STEP ||
		write.GetBegin().GetRecoveryPolicy() != pb.ActivationRecoveryPolicy_ACTIVATION_RECOVERY_POLICY_DURABLE_STEPS {
		t.Fatalf("write = %v", write)
	}
	payload, err := inlineActivationBytes(write.GetCompleted().GetOutput())
	if err != nil || string(payload) != `"loaded"` {
		t.Fatalf("written output = %s, %v", payload, err)
	}
	if _, ok := ctx.completedStepPayload("step:load:0"); !ok {
		t.Fatalf("a written step is memoized: %v", ctx.shared.completedSteps)
	}
}

func TestStepWriteRecordsALongStepAsStartedFirst(t *testing.T) {
	fire := fakeLateBeginClock(t)
	client := &writesEngineClient{}
	ctx := newWritesTestContext(client, "run-1", true)
	release := make(chan struct{})
	stepDone := make(chan error, 1)
	go func() {
		_, err := Step(ctx, "slow", func(*Context) (int, error) {
			<-release
			return 1, nil
		})
		stepDone <- err
	}()
	fire()
	waitForWrites(t, func() bool { writes, _, _ := client.counts(); return writes == 1 })
	close(release)
	if err := <-stepDone; err != nil {
		t.Fatalf("step: %v", err)
	}
	if len(client.writes) != 2 {
		t.Fatalf("writes = %d, want started then outcome", len(client.writes))
	}
	started := client.writes[0].GetRuns()[0].GetWrites()[0]
	settled := client.writes[1].GetRuns()[0].GetWrites()[0]
	if started.GetOutcome() != nil || settled.GetCompleted() == nil || started.GetStartedAtMs() != settled.GetStartedAtMs() {
		t.Fatalf("started=%v settled=%v", started, settled)
	}
}

func TestStepWriteDecidedReplayReturnsTheRecordedResult(t *testing.T) {
	client := &writesEngineClient{answer: func(_ int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		run := request.GetRuns()[0]
		begin := run.GetWrites()[0].GetBegin()
		id := activationID(run.GetProjectId(), run.GetRunId(), begin.GetParentActivationId(), begin.GetKind(), begin.GetStableKey())
		return &pb.WriteActivationsResponse{Runs: []*pb.RunActivationWriteResults{{
			RunId: run.GetRunId(),
			Writes: []*pb.ActivationWriteResult{{
				Outcome:      pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_DECIDED,
				ActivationId: id,
				Attempt:      1,
				Decision: &pb.BeginActivationResponse{
					Outcome:      pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY,
					ActivationId: id,
					Attempt:      1,
					ReplayResult: inlineActivationPayload([]byte(`"recorded"`)),
				},
			}},
		}}}, nil
	}}
	ctx := newWritesTestContext(client, "run-1", true)
	out, err := Step(ctx, "load", func(*Context) (string, error) { return "computed", nil })
	if err != nil || out != "recorded" {
		t.Fatalf("step = %q, %v; want the recorded result", out, err)
	}
	// The worker no longer knows what the run holds: the next step begins.
	if _, err := Step(ctx, "next", func(*Context) (string, error) { return "next", nil }); err != nil {
		t.Fatalf("next step: %v", err)
	}
	writes, begins, completes := client.counts()
	if writes != 1 || begins != 1 || completes != 1 {
		t.Fatalf("calls: writes=%d begins=%d completes=%d", writes, begins, completes)
	}
}

func TestStepWriteFallsBackToClassicCallsWhenTheRuntimeLacksTheRPC(t *testing.T) {
	client := &writesEngineClient{answer: func(int, *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		return nil, status.Error(codes.Unimplemented, "unknown method WriteActivations")
	}}
	writer := newEngineEventWriter(client)
	ctx := newWritesTestContextOn(writer, "run-1", true)
	ran := 0
	out, err := Step(ctx, "load", func(*Context) (string, error) {
		ran++
		return "loaded", nil
	})
	if err != nil || out != "loaded" || ran != 1 {
		t.Fatalf("step = %q, %v after %d runs", out, err, ran)
	}
	writes, begins, completes := client.counts()
	if writes != 1 || begins != 1 || completes != 1 {
		t.Fatalf("calls: writes=%d begins=%d completes=%d", writes, begins, completes)
	}
	payload, _ := inlineActivationBytes(client.completes[0].GetOutput())
	if string(payload) != `"loaded"` || string(client.completes[0].GetFenceToken()) != "fence-1" {
		t.Fatalf("classic completion = %v", client.completes[0])
	}
	// The whole worker stops trying, not only this run.
	other := newWritesTestContextOn(writer, "run-2", true)
	if other.stepWriteRecorder() != nil {
		t.Fatal("a runtime without WriteActivations turns step writes off for the worker")
	}
}

// In a cluster mid-upgrade, the coordinator answers UNSUPPORTED for the runs
// of an owner that doesn't serve WriteActivations yet.
func TestStepWriteFallsBackToClassicCallsOnAnUnsupportedResult(t *testing.T) {
	client := &writesEngineClient{answer: func(_ int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		response := &pb.WriteActivationsResponse{}
		for _, run := range request.GetRuns() {
			results := &pb.RunActivationWriteResults{RunId: run.GetRunId()}
			for range run.GetWrites() {
				results.Writes = append(results.Writes, &pb.ActivationWriteResult{
					Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_UNSUPPORTED,
				})
			}
			response.Runs = append(response.Runs, results)
		}
		return response, nil
	}}
	writer := newEngineEventWriter(client)
	ctx := newWritesTestContextOn(writer, "run-1", true)
	ran := 0
	out, err := Step(ctx, "load", func(*Context) (string, error) {
		ran++
		return "loaded", nil
	})
	if err != nil || out != "loaded" || ran != 1 {
		t.Fatalf("step = %q, %v after %d runs", out, err, ran)
	}
	writes, begins, completes := client.counts()
	if writes != 1 || begins != 1 || completes != 1 {
		t.Fatalf("calls: writes=%d begins=%d completes=%d", writes, begins, completes)
	}
	payload, _ := inlineActivationBytes(client.completes[0].GetOutput())
	if string(payload) != `"loaded"` {
		t.Fatalf("classic completion = %v", client.completes[0])
	}
	other := newWritesTestContextOn(writer, "run-2", true)
	if other.stepWriteRecorder() != nil {
		t.Fatal("an UNSUPPORTED result turns step writes off for the worker")
	}
}

// A second call with the same identity in one invocation doesn't run the
// body again: it goes to the classic begin, which replays what was recorded.
func TestStepWriteDoesNotRunAReusedKeyTwice(t *testing.T) {
	client := &writesEngineClient{beginAnswer: func(request *pb.BeginActivationRequest) *pb.BeginActivationResponse {
		return &pb.BeginActivationResponse{
			Outcome:      pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY,
			ActivationId: activationID(request.GetProjectId(), request.GetRunId(), request.GetParentActivationId(), request.GetKind(), request.GetStableKey()),
			Attempt:      1,
			ReplayResult: inlineActivationPayload([]byte(`"loaded"`)),
		}
	}}
	ctx := newWritesTestContext(client, "run-1", true)
	ran := 0
	body := func(*Context) (string, error) {
		ran++
		return "loaded", nil
	}
	for call := 0; call < 2; call++ {
		out, err := StepWithKey(ctx, "load", "same", body)
		if err != nil || out != "loaded" {
			t.Fatalf("call %d: step = %q, %v", call, out, err)
		}
	}
	writes, begins, _ := client.counts()
	if ran != 1 || writes != 1 || begins != 1 {
		t.Fatalf("ran=%d writes=%d begins=%d, want the body once, one write, then a begin", ran, writes, begins)
	}
}

// While a step runs under a write, a second call with its identity is
// refused as contended and its body doesn't run: a begin would admit it under
// the same fence and run the body twice.
func TestStepWriteRefusesTheSameKeyWhileItRuns(t *testing.T) {
	client := &writesEngineClient{}
	ctx := newWritesTestContext(client, "run-1", true)
	inFirst := make(chan struct{})
	release := make(chan struct{})
	firstDone := make(chan error, 1)
	go func() {
		_, err := StepWithKey(ctx, "load", "same", func(*Context) (string, error) {
			close(inFirst)
			<-release
			return "loaded", nil
		})
		firstDone <- err
	}()
	<-inFirst
	ran := false
	_, err := StepWithKey(ctx, "load", "same", func(*Context) (string, error) {
		ran = true
		return "again", nil
	})
	close(release)
	var activationErr *ActivationError
	if ran || !errors.As(err, &activationErr) || activationErr.Code != ActivationErrorContended {
		t.Fatalf("second call: ran=%v err=%v, want a contended error without running", ran, err)
	}
	if err := <-firstDone; err != nil {
		t.Fatalf("first call: %v", err)
	}
}

// A cancelled invocation doesn't start the body of a written step, as a
// begin would refuse it, even without a retry policy.
func TestStepWriteDoesNotRunTheBodyOnceCancelled(t *testing.T) {
	client := &writesEngineClient{}
	parent, cancel := context.WithCancel(context.Background())
	cancel()
	ctx := newWritesTestContextIn(parent, newEngineEventWriter(client), "run-1", true)
	ran := false
	_, err := Step(ctx, "load", func(*Context) (string, error) {
		ran = true
		return "loaded", nil
	})
	if ran || !errors.Is(err, context.Canceled) {
		t.Fatalf("ran=%v err=%v, want the body skipped with context.Canceled", ran, err)
	}
	if writes, begins, _ := client.counts(); writes != 0 || begins != 0 {
		t.Fatalf("writes=%d begins=%d, want no calls", writes, begins)
	}
}

// A long step whose start was recorded, when step writes then turn off for
// the worker, is settled under the start's fence: a begin would answer
// EXECUTE with that same fence.
func TestStepWriteSettlesALateStartedStepWhenWritesTurnOff(t *testing.T) {
	fire := fakeLateBeginClock(t)
	client := &writesEngineClient{answer: func(call int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		if call == 0 {
			response := writtenResponse(request, pb.ActivationStatus_ACTIVATION_STATUS_ACTIVE)
			response.GetRuns()[0].GetWrites()[0].FenceToken = []byte("late-fence")
			return response, nil
		}
		return nil, status.Error(codes.Unimplemented, "unknown method WriteActivations")
	}}
	ctx := newWritesTestContext(client, "run-1", true)
	release := make(chan struct{})
	type stepResult struct {
		out string
		err error
	}
	stepDone := make(chan stepResult, 1)
	go func() {
		out, err := Step(ctx, "slow", func(*Context) (string, error) {
			<-release
			return "done", nil
		})
		stepDone <- stepResult{out, err}
	}()
	fire()
	waitForWrites(t, func() bool { writes, _, _ := client.counts(); return writes == 1 })
	close(release)
	if got := <-stepDone; got.err != nil || got.out != "done" {
		t.Fatalf("step = %q, %v", got.out, got.err)
	}
	writes, begins, completes := client.counts()
	if writes != 2 || begins != 0 || completes != 1 {
		t.Fatalf("calls: writes=%d begins=%d completes=%d", writes, begins, completes)
	}
	if got := string(client.completes[0].GetFenceToken()); got != "late-fence" || client.completes[0].GetAttempt() != 1 {
		t.Fatalf("completion fence = %q attempt %d, want the late start's", got, client.completes[0].GetAttempt())
	}
}

func TestStepWriteUsesClassicCallsWithoutTheNegotiatedMark(t *testing.T) {
	client := &writesEngineClient{}
	ctx := newWritesTestContext(client, "run-1", false)
	if _, err := Step(ctx, "load", func(*Context) (string, error) { return "loaded", nil }); err != nil {
		t.Fatalf("step: %v", err)
	}
	writes, begins, completes := client.counts()
	if writes != 0 || begins != 1 || completes != 1 {
		t.Fatalf("calls: writes=%d begins=%d completes=%d", writes, begins, completes)
	}
}

func TestWorkerNegotiatesActivationWrites(t *testing.T) {
	invocation := func(t *testing.T, runtimeSupported []string, mark bool) Invocation {
		t.Helper()
		worker := NewWorker("svc", WithDurableActivationArtifact("0lJSBAIElTtKmSY0S/XeONW7020B5x6yW0xopTX5kkg="))
		if err := worker.applyProtocolNegotiation(runtimeSupported, nil); err != nil {
			t.Fatalf("negotiate: %v", err)
		}
		metadata := map[string]string{activationWritesV1Capability: "true", activationsRecordedMetadata: activationsRecordedNone}
		return worker.withActivationMetadata(Invocation{ID: "inv-1", RunID: "run-1", Metadata: metadata, nothingRecorded: mark}, Component{})
	}
	full := []string{durableActivationV1Capability, activationWritesV1Capability}
	if got := invocation(t, full, true).Metadata[activationWritesV1Capability]; got != "true" {
		t.Fatalf("negotiated, marked run: %q", got)
	}
	for name, test := range map[string]struct {
		runtime []string
		mark    bool
	}{
		"unmarked run":                   {full, false},
		"runtime without the capability": {[]string{durableActivationV1Capability}, true},
		"runtime without activations":    {[]string{activationWritesV1Capability}, true},
	} {
		if _, ok := invocation(t, test.runtime, test.mark).Metadata[activationWritesV1Capability]; ok {
			t.Fatalf("%s: step writes must stay off", name)
		}
	}
	t.Setenv(envActivationWrites, "classic")
	worker := NewWorker("svc", WithDurableActivationArtifact("0lJSBAIElTtKmSY0S/XeONW7020B5x6yW0xopTX5kkg="))
	if supported, _ := worker.protocolRegistrationCapabilities(); stringSliceContains(supported, activationWritesV1Capability) {
		t.Fatalf("the kill switch stops advertising step writes: %v", supported)
	}
	if got := invocation(t, full, true).Metadata[activationWritesV1Capability]; got != "" {
		t.Fatalf("the kill switch keeps step writes off: %q", got)
	}
}

// stepWritesSeenBy runs req through the worker's dispatch and returns the
// step-write keys the handler saw in its metadata.
func stepWritesSeenBy(t *testing.T, dispatch func(*Worker, *pb.DispatchComponentRequest)) (writes, mark string) {
	t.Helper()
	worker := NewWorker("svc", WithDurableActivationArtifact("0lJSBAIElTtKmSY0S/XeONW7020B5x6yW0xopTX5kkg="))
	if err := worker.applyProtocolNegotiation([]string{durableActivationV1Capability, activationWritesV1Capability}, nil); err != nil {
		t.Fatal(err)
	}
	if err := RegisterFunction(worker, "probe", func(ctx *Context, _ map[string]string) (map[string]string, error) {
		writes, mark = ctx.Metadata(activationWritesV1Capability), ctx.Metadata(activationsRecordedMetadata)
		return map[string]string{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	dispatch(worker, &pb.DispatchComponentRequest{
		InvocationId:  "run-1",
		ComponentName: "probe",
		ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
		InputData:     []byte(`{}`),
		Attempt:       1,
		LeaseId:       "lease-1",
		Metadata: map[string]string{
			activationsRecordedMetadata:  activationsRecordedNone,
			activationWritesV1Capability: "true",
		},
	})
	return writes, mark
}

// A pushed request's metadata is the caller's own, so its mark can't turn
// step writes on: only a pull job assignment can.
func TestPushedRequestCannotTurnStepWritesOn(t *testing.T) {
	writes, mark := stepWritesSeenBy(t, func(worker *Worker, req *pb.DispatchComponentRequest) {
		worker.stampPushExecutionAuthority(req)
		worker.dispatchServiceMessages(context.Background(), req)
	})
	if writes != "" || mark != "" {
		t.Fatalf("pushed request: %s=%q %s=%q, want both dropped", activationWritesV1Capability, writes, activationsRecordedMetadata, mark)
	}
}

// A pull job takes the mark from its assignment alone.
func TestPolledJobTakesTheMarkFromItsAssignment(t *testing.T) {
	for name, test := range map[string]struct {
		assignment map[string]string
		want       string
	}{
		"marked assignment":   {map[string]string{activationsRecordedMetadata: activationsRecordedNone}, "true"},
		"unmarked assignment": {map[string]string{}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			writes, mark := stepWritesSeenBy(t, func(worker *Worker, req *pb.DispatchComponentRequest) {
				job := &pb.JobAssignment{RunId: req.GetInvocationId(), Metadata: test.assignment}
				worker.dispatchInvocationMessages(context.Background(), req, polledInvocation(req, job))
			})
			if writes != test.want || mark != "" {
				t.Fatalf("%s=%q %s=%q, want %q and the mark dropped", activationWritesV1Capability, writes, activationsRecordedMetadata, mark, test.want)
			}
		})
	}
}

func testWriteTarget(runID string) activationWriteTarget {
	return activationWriteTarget{ProjectID: "project-1", RunID: runID, WorkerSessionID: "session-1", RunAuthority: []byte("r"), LeaseAuthority: []byte("l")}
}

func testStepWrite(key string) *pb.ActivationWrite {
	return &pb.ActivationWrite{Attempt: 1, Begin: &pb.BeginActivationRequest{Kind: pb.ActivationKind_ACTIVATION_KIND_STEP, StableKey: key}}
}

// queuedWriteCount is how many writes wait in the batcher, outside a call.
func queuedWriteCount(batcher *activationWriteBatcher) int {
	batcher.mu.Lock()
	defer batcher.mu.Unlock()
	count := 0
	for _, run := range batcher.runs {
		count += len(run.queued)
	}
	return count
}

// Every write gets its own run's answer: the runtime answers each run
// differently, so a result routed to another run's waiter fails the test.
func TestActivationWriteBatcherSendsConcurrentRunsInOneCall(t *testing.T) {
	client := &writesEngineClient{gate: make(chan struct{})}
	client.answer = func(_ int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		response := &pb.WriteActivationsResponse{}
		for _, run := range request.GetRuns() {
			results := &pb.RunActivationWriteResults{RunId: run.GetRunId()}
			for _, write := range run.GetWrites() {
				outcome := pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_WRITTEN
				if run.GetRunId() == "run-3" {
					outcome = pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_REPLAYED
				}
				results.Writes = append(results.Writes, &pb.ActivationWriteResult{
					Outcome: outcome,
					Message: run.GetRunId() + "/" + write.GetBegin().GetStableKey(),
				})
			}
			response.Runs = append(response.Runs, results)
		}
		return response, nil
	}
	// One call at a time, so writes made while it is open wait and go
	// together, as they do once every call is busy.
	batcher := &activationWriteBatcher{client: client, maxCalls: 1}
	var group sync.WaitGroup
	submit := func(runID, key string, want pb.ActivationWriteOutcome) {
		group.Add(1)
		go func() {
			defer group.Done()
			result, err := batcher.submit(context.Background(), testWriteTarget(runID), testStepWrite(key))
			if err != nil || result.GetOutcome() != want || result.GetMessage() != runID+"/"+key {
				t.Errorf("%s/%s: got %v, %v; want %v with its own message", runID, key, result, err, want)
			}
		}()
	}
	written := pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_WRITTEN
	submit("run-1", "a", written)
	waitForWrites(t, func() bool { writes, _, _ := client.counts(); return writes == 1 })
	submit("run-2", "b", written)
	waitForWrites(t, func() bool { return queuedWriteCount(batcher) == 1 })
	submit("run-3", "c", pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_REPLAYED)
	waitForWrites(t, func() bool { return queuedWriteCount(batcher) == 2 })
	submit("run-2", "d", written)
	waitForWrites(t, func() bool { return queuedWriteCount(batcher) == 3 })
	close(client.gate)
	group.Wait()
	if len(client.writes) != 2 {
		t.Fatalf("calls = %d, want the queued writes in one call", len(client.writes))
	}
	second := client.writes[1]
	if len(second.GetRuns()) != 2 || second.GetRuns()[0].GetRunId() != "run-2" || len(second.GetRuns()[0].GetWrites()) != 2 ||
		second.GetRuns()[0].GetWrites()[0].GetBegin().GetStableKey() != "b" || second.GetRuns()[0].GetWrites()[1].GetBegin().GetStableKey() != "d" {
		t.Fatalf("second call = %v", second)
	}
}

func TestStepWriteResendsTheSameWriteUntilItIsDecided(t *testing.T) {
	client := &writesEngineClient{answer: func(call int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		switch call {
		case 0:
			return &pb.WriteActivationsResponse{Runs: []*pb.RunActivationWriteResults{{
				RunId:  request.GetRuns()[0].GetRunId(),
				Writes: []*pb.ActivationWriteResult{{Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_RETRY}},
			}}}, nil
		case 1:
			return nil, status.Error(codes.Unavailable, "partition moving")
		default:
			return writtenResponse(request, pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED), nil
		}
	}}
	ctx := newWritesTestContext(client, "run-1", true)
	if _, err := Step(ctx, "load", func(*Context) (string, error) { return "loaded", nil }); err != nil {
		t.Fatalf("step: %v", err)
	}
	if len(client.writes) != 3 {
		t.Fatalf("calls = %d", len(client.writes))
	}
	first, _ := proto.MarshalOptions{Deterministic: true}.Marshal(client.writes[0])
	for _, resend := range client.writes[1:] {
		again, _ := proto.MarshalOptions{Deterministic: true}.Marshal(resend)
		if string(again) != string(first) {
			t.Fatal("a resend must carry the same bytes")
		}
	}
}

func TestStepWriteRetriesAFailedAttemptAsTheNextAttempt(t *testing.T) {
	client := &writesEngineClient{answer: func(call int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		if call == 0 {
			return writtenResponse(request, pb.ActivationStatus_ACTIVATION_STATUS_RETRY_READY), nil
		}
		return writtenResponse(request, pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED), nil
	}}
	ctx := newWritesTestContext(client, "run-1", true)
	plan, enabled, err := activationPlanForStep(ctx, "step:flaky:1", nil)
	if err != nil || !enabled {
		t.Fatalf("plan: %v %v", enabled, err)
	}
	calls := 0
	out, err := runStepWithRetries(ctx, "flaky", "step:flaky:1", plan, true, func(context.Context, string) (int, error) {
		calls++
		if calls == 1 {
			return 0, errors.New("transient")
		}
		return 7, nil
	}, &StepConfig{MaxAttempts: 2, InitialInterval: time.Millisecond, MaxInterval: time.Millisecond, Backoff: "constant"})
	if err != nil || out != 7 {
		t.Fatalf("retried step = %d, %v", out, err)
	}
	if len(client.writes) != 2 {
		t.Fatalf("writes = %d", len(client.writes))
	}
	failed := client.writes[0].GetRuns()[0].GetWrites()[0]
	completed := client.writes[1].GetRuns()[0].GetWrites()[0]
	if failed.GetAttempt() != 1 || !failed.GetFailed().GetRetryable() || completed.GetAttempt() != 2 || completed.GetCompleted() == nil {
		t.Fatalf("failed=%v completed=%v", failed, completed)
	}
}

func waitForWrites(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(time.Millisecond)
	}
}

// A runtime can only tell that a question was asked inside a step when it knows
// the step has started, and needs that to keep the run from a worker that would
// mix up its answers. So the start of every step around a question is recorded
// before the run pauses, and not a second later.
func TestAQuestionInsideAStepIsAskedOnceTheStepsAroundItAreRecorded(t *testing.T) {
	ask := func(t *testing.T, client *writesEngineClient, started int) func(*Context) (string, error) {
		return func(sctx *Context) (string, error) {
			_, err := sctx.AskUser(UserInputRequest{Prompt: "Go on?"})
			if !IsWaitingForUserInput(err) {
				t.Errorf("AskUser = %v, want the run to pause", err)
			}
			if writes, begins, _ := client.counts(); writes != started || begins != 0 {
				t.Errorf("writes = %d, begins = %d when the run pauses, want %d started steps", writes, begins, started)
			}
			return "", err
		}
	}
	runs := map[string]func(*testing.T, *writesEngineClient, *Context) error{
		"a step": func(t *testing.T, client *writesEngineClient, ctx *Context) error {
			_, err := Step(ctx, "ask", ask(t, client, 1))
			return err
		},
		"a step inside another": func(t *testing.T, client *writesEngineClient, ctx *Context) error {
			_, err := Step(ctx, "outer", func(outer *Context) (string, error) {
				return Step(outer, "ask", ask(t, client, 2))
			})
			return err
		},
		"a declared step": func(t *testing.T, client *writesEngineClient, ctx *Context) error {
			body := ask(t, client, 1)
			step, err := NewStep("ask", func(sctx *Context, _ string) (string, error) { return body(sctx) })
			if err != nil {
				return err
			}
			_, err = step.Execute(ctx, "", "key")
			return err
		},
	}
	for name, run := range runs {
		t.Run(name, func(t *testing.T) {
			fakeLateBeginClock(t)
			client := &writesEngineClient{answer: func(_ int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
				response := writtenResponse(request, pb.ActivationStatus_ACTIVATION_STATUS_ACTIVE)
				for _, run := range response.GetRuns() {
					for _, result := range run.GetWrites() {
						result.FenceToken = []byte("fence-1")
					}
				}
				return response, nil
			}}
			ctx := newWritesTestContext(client, "run-1", true)
			if err := run(t, client, ctx); !IsWaitingForUserInput(err) {
				t.Fatalf("err = %v, want the run to pause", err)
			}
			for _, request := range client.writes {
				for _, runWrites := range request.GetRuns() {
					for _, write := range runWrites.GetWrites() {
						if write.GetOutcome() != nil {
							t.Errorf("a step that paused has an outcome: %v", write)
						}
					}
				}
			}
		})
	}
}

// A start that can't be recorded asks nothing: a person could answer a question
// that the runtime wouldn't know was inside a step.
func TestAQuestionIsNotAskedWhenItsStepCantBeRecorded(t *testing.T) {
	fakeLateBeginClock(t)
	inner := &writesEngineClient{}
	inner.answer = lateBeginRecordsNothing(func(int, *pb.RunActivationWrites, *pb.ActivationWrite) *pb.ActivationWriteResult {
		return &pb.ActivationWriteResult{Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_WRITTEN, Attempt: 1}
	})
	ctx := newWritesTestContext(&firstStepBeginFails{writesEngineClient: inner}, "run-1", true)
	_, _ = Step(ctx, "ask", func(sctx *Context) (string, error) {
		_, err := sctx.AskUser(UserInputRequest{Prompt: "Go on?"})
		if err == nil || IsWaitingForUserInput(err) {
			t.Errorf("AskUser = %v, want the error of the begin", err)
		}
		return "", err
	})
	for _, event := range ctx.Events() {
		if event.Type == "approval.requested" || event.Type == "workflow.paused" {
			t.Errorf("the run emitted %s", event.Type)
		}
	}
}
