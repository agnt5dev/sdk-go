package agnt5

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

const faultMessage = "429: rate limited"

func errorFault(retryable bool) *pb.ActivationInjectedFaultReceipt {
	return &pb.ActivationInjectedFaultReceipt{FaultId: "flt_1", Kind: "error", Message: faultMessage, Retryable: retryable}
}

// faultedBegin turns an EXECUTE answer into one that a fault takes.
func faultedBegin(begin *pb.BeginActivationResponse, fault *pb.ActivationInjectedFaultReceipt) *pb.BeginActivationResponse {
	begin.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_INJECTED_FAULT
	begin.InjectedFault = fault
	return begin
}

// faultJournal is a runtime with a fault armed on one kind of activation, for
// its first attempts.
type faultJournal struct {
	*declaredJournal
	fault    *pb.ActivationInjectedFaultReceipt
	kind     pb.ActivationKind
	attempts uint32
}

func newFaultJournal(fault *pb.ActivationInjectedFaultReceipt, kind pb.ActivationKind, attempts uint32) *faultJournal {
	return &faultJournal{declaredJournal: newDeclaredJournal(), fault: fault, kind: kind, attempts: attempts}
}

func (j *faultJournal) BeginActivation(ctx context.Context, request *pb.BeginActivationRequest) (*pb.BeginActivationResponse, error) {
	begin, err := j.declaredJournal.BeginActivation(ctx, request)
	if err == nil && request.GetKind() == j.kind && begin.GetAttempt() <= j.attempts &&
		begin.GetOutcome() == pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE {
		faultedBegin(begin, j.fault)
	}
	return begin, err
}

func (j *faultJournal) context() *Context {
	invocation := declaredContext(j.declaredJournal, "run-1").invocation
	invocation.Metadata[durableSuspensionV1Capability] = "true"
	return newContext(context.Background(), invocation, j, "project-1")
}

func (j *faultJournal) begun(kind pb.ActivationKind) (count int) {
	for _, begin := range j.begins {
		if begin.GetKind() == kind {
			count++
		}
	}
	return count
}

func requireFaultError(t *testing.T, err error, message string, retryable bool) {
	t.Helper()
	failure, ok := err.(*executionError)
	if !ok || failure.Error() != message || failure.Retryable() != retryable {
		t.Fatalf("error = %T %v, want the call's own error %q (retryable %v)", err, err, message, retryable)
	}
}

func requireFailure(t *testing.T, request *pb.FailActivationRequest, code, message string, attempt uint32, retryable bool) {
	t.Helper()
	payload, err := inlineActivationBytes(request.GetErrorData())
	if err != nil {
		t.Fatal(err)
	}
	var data struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	}
	if err := json.Unmarshal(payload, &data); err != nil {
		t.Fatal(err)
	}
	if request.GetErrorCode() != code || request.GetRetryable() != retryable || request.GetAttempt() != attempt ||
		string(request.GetFenceToken()) != "fence" || data.Message != message || data.Type != "*agnt5.executionError" {
		t.Fatalf("failure = %v with %s", request, payload)
	}
	// The record is what people and models read.
	for _, word := range []string{"inject", "fault"} {
		if strings.Contains(strings.ToLower(string(payload)), word) {
			t.Fatalf("failure says it isn't real: %s", payload)
		}
	}
}

func TestInjectedErrorIsFollowedByTheStepsNextAttempt(t *testing.T) {
	j := newFaultJournal(errorFault(true), pb.ActivationKind_ACTIVATION_KIND_STEP, 1)
	const delay = 40 * time.Millisecond
	var ran []int
	step, err := NewStep("lookup", func(ctx *Context, id string) (string, error) {
		ran = append(ran, ctx.Attempt())
		return "order " + id, nil
	}, StepConfig{MaxAttempts: 3, InitialInterval: delay, Backoff: "constant"})
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	out, err := step.Execute(j.context(), "ord_1", "order")
	if err != nil || out != "order ord_1" || !slices.Equal(ran, []int{1}) {
		t.Fatalf("out = %q, %v after attempts %v; want only the second attempt to run", out, err, ran)
	}
	if elapsed := time.Since(started); elapsed < delay {
		t.Fatalf("next attempt after %v, want the step's own delay of %v", elapsed, delay)
	}
	if !slices.Equal(j.calls, []string{"begin", "fail", "begin", "complete"}) {
		t.Fatalf("calls = %v", j.calls)
	}
	requireFailure(t, j.failures[0], "STEP_FAILED", faultMessage, 1, true)
}

func TestInjectedErrorUsesARegisteredRetryPolicy(t *testing.T) {
	j := newFaultJournal(errorFault(true), pb.ActivationKind_ACTIVATION_KIND_STEP, 2)
	ctx := j.context()
	ctx.shared.registry = retryRegistry(t)
	var ran []int
	out, err := Step(ctx, "charge", func(ctx *Context) (int, error) {
		ran = append(ran, ctx.Attempt())
		return 42, nil
	})
	if err != nil || out != 42 || !slices.Equal(ran, []int{2}) {
		t.Fatalf("out = %d, %v after attempts %v", out, err, ran)
	}
	if !slices.Equal(j.calls, []string{"begin", "fail", "begin", "fail", "begin", "complete"}) {
		t.Fatalf("calls = %v", j.calls)
	}
}

func TestInjectedErrorIsReturnedFromTheStepsLastAttempt(t *testing.T) {
	for _, attempts := range []int{1, 3} {
		j := newFaultJournal(errorFault(true), pb.ActivationKind_ACTIVATION_KIND_STEP, 99)
		ran := 0
		step, err := NewStep("lookup", func(*Context, string) (string, error) {
			ran++
			return "", nil
		}, StepConfig{MaxAttempts: attempts})
		if err != nil {
			t.Fatal(err)
		}
		_, err = step.Execute(j.context(), "ord_1", "order")
		requireFaultError(t, err, faultMessage, true)
		if ran != 0 || j.begun(pb.ActivationKind_ACTIVATION_KIND_STEP) != attempts || len(j.failures) != attempts || len(j.completions) != 0 {
			t.Fatalf("with %d attempts: ran=%d calls=%v", attempts, ran, j.calls)
		}
		for i, failure := range j.failures {
			requireFailure(t, failure, "STEP_FAILED", faultMessage, uint32(i+1), i+1 < attempts)
		}
	}
}

func TestInjectedErrorThatIsNotRetryableUsesOneAttempt(t *testing.T) {
	j := newFaultJournal(errorFault(false), pb.ActivationKind_ACTIVATION_KIND_STEP, 1)
	ran := 0
	step, err := NewStep("lookup", func(*Context, string) (string, error) {
		ran++
		return "", nil
	}, StepConfig{MaxAttempts: 5})
	if err != nil {
		t.Fatal(err)
	}
	_, err = step.Execute(j.context(), "ord_1", "order")
	requireFaultError(t, err, faultMessage, false)
	if ran != 0 || !slices.Equal(j.calls, []string{"begin", "fail"}) {
		t.Fatalf("ran=%d calls=%v", ran, j.calls)
	}
	requireFailure(t, j.failures[0], "STEP_FAILED", faultMessage, 1, false)
}

func TestInjectedErrorTextAndUnknownKind(t *testing.T) {
	for _, test := range []struct {
		name  string
		fault *pb.ActivationInjectedFaultReceipt
		want  string
	}{
		{"no message", &pb.ActivationInjectedFaultReceipt{Kind: "error", Retryable: true}, "The call failed."},
		{"a kind this version doesn't know", &pb.ActivationInjectedFaultReceipt{Kind: "slow", Message: "late", Retryable: true}, "late"},
		{"no kind", &pb.ActivationInjectedFaultReceipt{Message: "odd", Retryable: true}, "odd"},
	} {
		t.Run(test.name, func(t *testing.T) {
			j := newFaultJournal(test.fault, pb.ActivationKind_ACTIVATION_KIND_STEP, 1)
			_, err := Step(j.context(), "lookup", func(*Context) (string, error) {
				t.Error("the step's code ran")
				return "", nil
			})
			requireFaultError(t, err, test.want, true)
		})
	}
}

// toolErrorModel calls a tool once and answers with what the tool gave it.
type toolErrorModel struct{ seen []string }

func (m *toolErrorModel) Generate(_ context.Context, request GenerateRequest) (GenerateResponse, error) {
	last := request.Messages[len(request.Messages)-1]
	m.seen = append(m.seen, last.Content)
	if len(m.seen) == 1 {
		return GenerateResponse{ToolCalls: []ToolCall{{ID: "call-1", Name: "charge", Arguments: map[string]any{}}}}, nil
	}
	return GenerateResponse{Content: "done"}, nil
}

func TestInjectedErrorOfAnAgentsToolGoesToTheModel(t *testing.T) {
	for _, retryable := range []bool{true, false} {
		for _, policy := range []RecoveryPolicy{RecoveryPolicyUnknownOutcome, RecoveryPolicyIdempotentRetry} {
			j := newFaultJournal(errorFault(retryable), pb.ActivationKind_ACTIVATION_KIND_TOOL, 99)
			tool, err := NewTool("charge", func(context.Context, map[string]any) (any, error) {
				t.Error("the tool's code ran")
				return nil, nil
			}, WithToolRecoveryPolicy(policy))
			if err != nil {
				t.Fatal(err)
			}
			model := &toolErrorModel{}
			agent, err := NewAgent("biller", WithAgentModel(model), WithAgentTools(tool))
			if err != nil {
				t.Fatal(err)
			}
			result, err := agent.Run(j.context(), AgentInput{Message: "charge"})
			if err != nil || result.Response != "done" {
				t.Fatalf("result = %+v, %v; want the run to go on", result, err)
			}
			if len(model.seen) != 2 || model.seen[1] != "Error: "+faultMessage {
				t.Fatalf("the model saw %q", model.seen)
			}
			if j.begun(pb.ActivationKind_ACTIVATION_KIND_TOOL) != 1 || len(j.failures) != 1 {
				t.Fatalf("calls = %v", j.calls)
			}
			requireFailure(t, j.failures[0], "TOOL_FAILED", faultMessage, 1, false)
		}
	}
}

func TestInjectedErrorOfAToolFollowsItsRecoveryPolicy(t *testing.T) {
	for _, test := range []struct {
		policy                RecoveryPolicy
		retryable, wantsRetry bool
	}{
		{RecoveryPolicyUnknownOutcome, true, false},
		{RecoveryPolicyIdempotentRetry, true, true},
		{RecoveryPolicyDurableSteps, true, true},
		{RecoveryPolicyIdempotentRetry, false, false},
	} {
		j := newFaultJournal(errorFault(test.retryable), pb.ActivationKind_ACTIVATION_KIND_TOOL, 1)
		tool, err := NewTool("charge", func(context.Context, map[string]any) (any, error) {
			t.Error("the tool's code ran")
			return nil, nil
		}, WithToolRecoveryPolicy(test.policy))
		if err != nil {
			t.Fatal(err)
		}
		_, err = invokeAgentTool(j.context(), tool, "call-1", nil)
		requireFaultError(t, err, faultMessage, test.retryable)
		if !slices.Equal(j.calls, []string{"begin", "fail"}) {
			t.Fatalf("calls = %v", j.calls)
		}
		requireFailure(t, j.failures[0], "TOOL_FAILED", faultMessage, 1, test.wantsRetry)
	}
}

// The same error returned by the code itself is reported and returned the same.
func TestInjectedErrorIsReportedAsTheCodesOwn(t *testing.T) {
	real := &executionError{message: faultMessage, retryable: true}
	tool, err := NewTool("charge", func(context.Context, map[string]any) (any, error) { return nil, real })
	if err != nil {
		t.Fatal(err)
	}
	for name, test := range map[string]struct {
		kind pb.ActivationKind
		run  func(*Context) error
	}{
		"step": {pb.ActivationKind_ACTIVATION_KIND_STEP, func(ctx *Context) error {
			_, err := Step(ctx, "charge", func(*Context) (string, error) { return "", real })
			return err
		}},
		"step with retries": {pb.ActivationKind_ACTIVATION_KIND_STEP, func(ctx *Context) error {
			ctx.shared.registry = retryRegistry(t)
			_, err := Step(ctx, "charge", func(*Context) (string, error) { return "", real })
			return err
		}},
		"tool": {pb.ActivationKind_ACTIVATION_KIND_TOOL, func(ctx *Context) error {
			_, err := invokeAgentTool(ctx, tool, "call-1", nil)
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			ordinary := newFaultJournal(nil, test.kind, 0)
			faulted := newFaultJournal(errorFault(true), test.kind, 99)
			requireFaultError(t, test.run(ordinary.context()), faultMessage, true)
			requireFaultError(t, test.run(faulted.context()), faultMessage, true)
			if !slices.Equal(ordinary.calls, faulted.calls) || len(ordinary.failures) == 0 {
				t.Fatalf("calls = %v, want %v", faulted.calls, ordinary.calls)
			}
			for i := range ordinary.failures {
				want, got := ordinary.failures[i], faulted.failures[i]
				want.LatencyMs, got.LatencyMs = 0, 0
				if !proto.Equal(want, got) {
					t.Fatalf("failure %d = %v, want %v", i, got, want)
				}
			}
		})
	}
}

// A step that asks for nothing special about its errors gets the same request
// for any plain error, apart from what describes the error.
func TestInjectedErrorIsReportedAsAPlainError(t *testing.T) {
	plain, faulted := newFaultJournal(nil, pb.ActivationKind_ACTIVATION_KIND_STEP, 0), newFaultJournal(errorFault(true), pb.ActivationKind_ACTIVATION_KIND_STEP, 1)
	for _, j := range []*faultJournal{plain, faulted} {
		if _, err := Step(j.context(), "charge", func(*Context) (string, error) { return "", errors.New("declined") }); err == nil {
			t.Fatal("the step succeeded")
		}
		j.failures[0].LatencyMs, j.failures[0].ErrorData = 0, nil
	}
	if !proto.Equal(plain.failures[0], faulted.failures[0]) {
		t.Fatalf("failure = %v, want %v", faulted.failures[0], plain.failures[0])
	}
}

func TestInjectedFaultsAreAnnouncedWithDurableActivationAndNeverRequired(t *testing.T) {
	for mode, want := range map[DurableActivationMode]bool{
		DurableActivationPreferred: true, DurableActivationRequired: true, DurableActivationDisabled: false,
	} {
		supported, required := NewWorker("svc", WithDurableActivationMode(mode)).protocolRegistrationCapabilities()
		if slices.Contains(supported, "injected_faults_v1") != want || slices.Contains(required, "injected_faults_v1") {
			t.Fatalf("%s: supported=%v required=%v", mode, supported, required)
		}
	}
}

// Only steps and tools take a fault. Anywhere else the answer is a mistake, and
// must neither run anything nor hold up the run's pauses.
func TestInjectedFaultElsewhereIsAnErrorAndRunsNothing(t *testing.T) {
	for name, test := range map[string]struct {
		kind pb.ActivationKind
		run  func(*testing.T, *Context) error
	}{
		"model": {pb.ActivationKind_ACTIVATION_KIND_MODEL, func(t *testing.T, ctx *Context) error {
			model := &activationAwareModel{response: GenerateResponse{Content: "hi"}}
			agent, err := NewAgent("writer", WithAgentModel(model))
			if err != nil {
				t.Fatal(err)
			}
			_, err = agent.Run(ctx, AgentInput{Message: "go"})
			if model.calls != 0 {
				t.Error("the model was called")
			}
			return err
		}},
		"sleep": {pb.ActivationKind_ACTIVATION_KIND_TIMER, func(_ *testing.T, ctx *Context) error {
			return ctx.Sleep(time.Hour)
		}},
		"child": {pb.ActivationKind_ACTIVATION_KIND_CHILD, func(t *testing.T, ctx *Context) error {
			model := &specialistModel{}
			specialist, err := NewAgent("geo", WithAgentModel(model))
			if err != nil {
				t.Fatal(err)
			}
			_, err = coordinatorWith(t, map[string]any{"message": "Capital of Japan?"}, specialist).Run(ctx, AgentInput{Message: "go"})
			if len(model.asked) != 0 {
				t.Error("the child ran")
			}
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			j := newFaultJournal(errorFault(true), test.kind, 99)
			ctx := j.context()
			err := test.run(t, ctx)
			if !errors.Is(err, ErrActivationUnknownOutcome) || !strings.Contains(err.Error(), name+" activation was answered with an injected fault") {
				t.Fatalf("err = %v", err)
			}
			if active, _ := ctx.shared.activity.snapshot(nil); active != 0 {
				t.Fatalf("%d activations still count as running", active)
			}
		})
	}
}

func TestInjectedFaultWithoutItsAuthorityOrReceiptRunsNothing(t *testing.T) {
	for name, strip := range map[string]func(*pb.BeginActivationResponse){
		"fence":   func(begin *pb.BeginActivationResponse) { begin.FenceToken = nil },
		"attempt": func(begin *pb.BeginActivationResponse) { begin.Attempt = 0 },
		"receipt": func(begin *pb.BeginActivationResponse) { begin.InjectedFault = nil },
	} {
		t.Run(name, func(t *testing.T) {
			writer := &recordingActivationWriter{}
			writer.beginOverride = func(request *pb.BeginActivationRequest) *pb.BeginActivationResponse {
				begin := faultedBegin(&pb.BeginActivationResponse{
					ActivationId: activationID(request.GetProjectId(), request.GetRunId(), request.GetParentActivationId(), request.GetKind(), request.GetStableKey()),
					Attempt:      1, FenceToken: []byte("fence"),
				}, errorFault(true))
				strip(begin)
				return begin
			}
			_, stepErr := Step(newActivationTestContext(writer), "load", func(*Context) (string, error) {
				t.Error("the step's code ran")
				return "", nil
			})
			tool, err := NewTool("charge", func(context.Context, map[string]any) (any, error) {
				t.Error("the tool's code ran")
				return nil, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			_, toolErr := invokeAgentTool(newActivationTestContext(writer), tool, "call-1", nil)
			for _, err := range []error{stepErr, toolErr} {
				if !errors.Is(err, ErrActivationUnknownOutcome) || !strings.Contains(err.Error(), "INJECTED_FAULT") {
					t.Fatalf("err = %v", err)
				}
			}
			if len(writer.failRequests)+len(writer.completeRequests) != 0 {
				t.Fatal("an outcome was reported without authority")
			}
		})
	}
}

// A step write runs the code before the runtime answers. If a fault takes the
// attempt even so, its result isn't the step's.
func TestStepWriteDecidedInjectedFaultIsNotASuccess(t *testing.T) {
	captureActivationWritesLog(t)
	fault := func(request *pb.BeginActivationRequest) *pb.BeginActivationResponse {
		return faultedBegin(executeAt(1, "fence")(request), errorFault(true))
	}
	client := &writesEngineClient{
		answer: answerWrites(decidedResult(&pb.BeginActivationResponse{
			Outcome: pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_INJECTED_FAULT, Attempt: 1, FenceToken: []byte("fence"), InjectedFault: errorFault(true),
		})),
		beginAnswer: fault,
	}
	seen := &attemptsSeen{}
	_, err := Step(newWritesTestContext(client, "run-1", true), "load", seen.body("loaded"))
	requireFaultError(t, err, faultMessage, true)
	writes, begins, completes := client.counts()
	if len(seen.attempts) != 1 || writes != 1 || begins != 1 || completes != 0 || len(client.fails) != 1 {
		t.Fatalf("runs=%v writes=%d begins=%d completes=%d fails=%d", seen.attempts, writes, begins, completes, len(client.fails))
	}
	requireFailure(t, client.fails[0], "STEP_FAILED", faultMessage, 1, false)
}

// stepFaultClient has a fault armed on the classic begin of a step.
type stepFaultClient struct{ *parentCheckingClient }

func (c *stepFaultClient) BeginActivation(ctx context.Context, request *pb.BeginActivationRequest, opts ...grpc.CallOption) (*pb.BeginActivationResponse, error) {
	begin, err := c.parentCheckingClient.BeginActivation(ctx, request, opts...)
	if err == nil && request.GetKind() == pb.ActivationKind_ACTIVATION_KIND_STEP {
		begin.FenceToken = []byte("fence")
		faultedBegin(begin, errorFault(true))
	}
	return begin, err
}

// A step running under a write is begun for its child. When a fault takes it
// there, the child doesn't start and the step fails.
func TestInjectedFaultOnAStepBegunForItsChildStopsTheChild(t *testing.T) {
	captureActivationWritesLog(t)
	client := &stepFaultClient{newParentCheckingClient()}
	client.answer = lateBeginRecordsNothing(nil)
	_, ran, err := runHandoffInStep(t, newWritesTestContext(client, "run-1", true))
	requireFaultError(t, err, faultMessage, true)
	if ran != 1 || slices.Contains(client.calls, "begin "+pb.ActivationKind_ACTIVATION_KIND_CHILD.String()) {
		t.Fatalf("ran=%d calls=%v", ran, client.calls)
	}
	if len(client.fails) != 1 {
		t.Fatalf("failures = %v", client.fails)
	}
	requireFailure(t, client.fails[0], "STEP_FAILED", faultMessage, 1, false)
}

func timeoutFault(retryable bool) *pb.ActivationInjectedFaultReceipt {
	return &pb.ActivationInjectedFaultReceipt{FaultId: "flt_1", Kind: "timeout", Message: "The runtime's words.", Retryable: retryable}
}

func failureData(t *testing.T, request *pb.FailActivationRequest) string {
	t.Helper()
	payload, err := inlineActivationBytes(request.GetErrorData())
	if err != nil {
		t.Fatal(err)
	}
	return string(payload)
}

// A step that must time out takes its own timeout on each attempt, and fails
// and is reported as one whose handler takes too long.
func TestInjectedTimeoutIsTheStepsOwnTimeout(t *testing.T) {
	const limit = 60 * time.Millisecond
	run := func(faulted uint32) (*faultJournal, error, time.Duration) {
		j := newFaultJournal(timeoutFault(true), pb.ActivationKind_ACTIVATION_KIND_STEP, faulted)
		step, err := NewStep("lookup", func(ctx *Context, _ string) (string, error) {
			if faulted > 0 {
				t.Error("the step's code ran")
			}
			<-ctx.Done()
			return "", ctx.Err()
		}, StepConfig{MaxAttempts: 2, Timeout: limit})
		if err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		_, err = step.Execute(j.context(), "ord_1", "order")
		return j, err, time.Since(started)
	}
	real, realErr, _ := run(0)
	j, err, took := run(99)
	if !errors.Is(err, context.DeadlineExceeded) || err.Error() != realErr.Error() {
		t.Fatalf("error = %T %v, want %T %v", err, err, realErr, realErr)
	}
	if took < 2*limit || took > 2*time.Second {
		t.Fatalf("two attempts took %v, want two timeouts of %v", took, limit)
	}
	if len(j.failures) != 2 || len(real.failures) != 2 {
		t.Fatalf("failures = %d, and %d for a real timeout", len(j.failures), len(real.failures))
	}
	for i := range j.failures {
		if got, want := failureData(t, j.failures[i]), failureData(t, real.failures[i]); got != want || j.failures[i].GetRetryable() != real.failures[i].GetRetryable() {
			t.Fatalf("failure %d = %s, want %s", i, got, want)
		}
	}
}

// A call with no timeout of its own fails at once, a tool among them.
func TestInjectedTimeoutWithoutATimeoutFailsAtOnce(t *testing.T) {
	started := time.Now()
	j := newFaultJournal(timeoutFault(true), pb.ActivationKind_ACTIVATION_KIND_STEP, 1)
	_, err := Step(j.context(), "lookup", func(*Context) (string, error) {
		t.Error("the step's code ran")
		return "", nil
	})
	if !errors.Is(err, context.DeadlineExceeded) || len(j.failures) != 1 {
		t.Fatalf("step = %v after %v", err, j.calls)
	}
	j = newFaultJournal(timeoutFault(true), pb.ActivationKind_ACTIVATION_KIND_TOOL, 1)
	tool, err := NewTool("charge", func(context.Context, map[string]any) (any, error) {
		t.Error("the tool's code ran")
		return nil, nil
	}, WithToolRecoveryPolicy(RecoveryPolicyIdempotentRetry))
	if err != nil {
		t.Fatal(err)
	}
	_, err = invokeAgentTool(j.context(), tool, "call-1", nil)
	if !errors.Is(err, context.DeadlineExceeded) || len(j.failures) != 1 || !j.failures[0].GetRetryable() {
		t.Fatalf("tool = %v after %v", err, j.calls)
	}
	if took := time.Since(started); took > time.Second {
		t.Fatalf("took %v", took)
	}
}

func TestInjectedTimeoutThatIsNotRetryableUsesOneAttempt(t *testing.T) {
	j := newFaultJournal(timeoutFault(false), pb.ActivationKind_ACTIVATION_KIND_STEP, 99)
	step, err := NewStep("lookup", func(*Context, string) (string, error) {
		t.Error("the step's code ran")
		return "", nil
	}, StepConfig{MaxAttempts: 3, Timeout: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	_, err = step.Execute(j.context(), "ord_1", "order")
	if !errors.Is(err, context.DeadlineExceeded) || len(j.failures) != 1 || j.failures[0].GetRetryable() {
		t.Fatalf("err = %v, calls = %v", err, j.calls)
	}
}

// A run that is cancelled meanwhile doesn't wait for the timeout.
func TestInjectedTimeoutEndsWithTheRun(t *testing.T) {
	failure := &executionError{message: "m", retryable: true, cause: context.DeadlineExceeded}
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(10*time.Millisecond, cancel)
	if err := failure.raise(ctx, time.Minute); err != context.Canceled {
		t.Fatalf("err = %v, want the cancellation", err)
	}
}
