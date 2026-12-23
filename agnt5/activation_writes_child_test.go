package agnt5

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// parentCheckingClient refuses a CHILD begin whose parent has no started
// record, as the runtime does, and records the order of the calls it gets.
type parentCheckingClient struct {
	*writesEngineClient
	mu      sync.Mutex
	started map[string]bool
	refused []string
	calls   []string
	// lateBegin, when set, answers a write that carries no outcome.
	lateBegin func(*pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error)
}

func newParentCheckingClient() *parentCheckingClient {
	return &parentCheckingClient{writesEngineClient: &writesEngineClient{}, started: map[string]bool{}}
}

func (c *parentCheckingClient) WriteActivations(ctx context.Context, request *pb.WriteActivationsRequest, opts ...grpc.CallOption) (*pb.WriteActivationsResponse, error) {
	lateBegin := false
	for _, run := range request.GetRuns() {
		for _, write := range run.GetWrites() {
			lateBegin = lateBegin || write.GetOutcome() == nil
		}
	}
	c.mu.Lock()
	if lateBegin {
		c.calls = append(c.calls, "late-begin")
	} else {
		c.calls = append(c.calls, "write")
	}
	answer := c.lateBegin
	c.mu.Unlock()
	if lateBegin && answer != nil {
		c.writesEngineClient.mu.Lock()
		c.writesEngineClient.writes = append(c.writesEngineClient.writes, request)
		c.writesEngineClient.mu.Unlock()
		return answer(request)
	}
	c.mu.Lock()
	for _, run := range request.GetRuns() {
		for _, write := range run.GetWrites() {
			begin := write.GetBegin()
			c.started[activationID(run.GetProjectId(), run.GetRunId(), begin.GetParentActivationId(), begin.GetKind(), begin.GetStableKey())] = true
		}
	}
	c.mu.Unlock()
	response, err := c.writesEngineClient.WriteActivations(ctx, request, opts...)
	if err == nil && lateBegin {
		for _, run := range response.GetRuns() {
			for _, result := range run.GetWrites() {
				result.Status = pb.ActivationStatus_ACTIVATION_STATUS_ACTIVE
				result.FenceToken = []byte("late-fence")
			}
		}
	}
	return response, err
}

func (c *parentCheckingClient) BeginActivation(ctx context.Context, request *pb.BeginActivationRequest, opts ...grpc.CallOption) (*pb.BeginActivationResponse, error) {
	c.mu.Lock()
	if kind := request.GetKind(); kind == pb.ActivationKind_ACTIVATION_KIND_STEP || kind == pb.ActivationKind_ACTIVATION_KIND_CHILD {
		c.calls = append(c.calls, "begin "+kind.String())
	}
	if request.GetKind() == pb.ActivationKind_ACTIVATION_KIND_CHILD && request.GetParentActivationId() != "" && !c.started[request.GetParentActivationId()] {
		c.refused = append(c.refused, request.GetParentActivationId())
		c.mu.Unlock()
		return nil, status.Error(codes.FailedPrecondition, "parent activation "+request.GetParentActivationId()+" is not active")
	}
	c.started[activationID(request.GetProjectId(), request.GetRunId(), request.GetParentActivationId(), request.GetKind(), request.GetStableKey())] = true
	c.mu.Unlock()
	return c.writesEngineClient.BeginActivation(ctx, request, opts...)
}

// runHandoffInStep runs an agent that hands off to another, inside a step.
func runHandoffInStep(t *testing.T, ctx *Context) (AgentResult, int, error) {
	t.Helper()
	target, err := NewAgent("researcher", WithAgentModel(&activationAwareModel{response: GenerateResponse{Content: "handled"}}))
	if err != nil {
		t.Fatal(err)
	}
	source, err := NewAgent("router",
		WithAgentModel(&handoffCallingTestModel{toolName: handoffToolName(target.Name)}),
		WithAgentHandoffs(Handoff{Agent: target, JoinPolicy: ChildJoinPolicyRequired}))
	if err != nil {
		t.Fatal(err)
	}
	ran := 0
	out, stepErr := Step(ctx, "draft", func(sctx *Context) (AgentResult, error) {
		ran++
		return source.Run(sctx, AgentInput{Message: "start"})
	})
	return out, ran, stepErr
}

// A handoff inside a written step records the step's start, and waits for
// it, before the child begins, so the child finds its parent active. The
// step's outcome is then one write under that start.
func TestStepWriteRecordsTheStartBeforeAChildBegins(t *testing.T) {
	client := newParentCheckingClient()
	ctx := newWritesTestContext(client, "run-1", true)
	out, ran, err := runHandoffInStep(t, ctx)
	if err != nil || out.Response != "handled" || ran != 1 {
		t.Fatalf("step = %+v, %v after %d runs", out, err, ran)
	}
	if len(client.refused) != 0 {
		t.Fatalf("child begins refused under parents %v", client.refused)
	}
	want := []string{"late-begin", "begin " + pb.ActivationKind_ACTIVATION_KIND_CHILD.String(), "write"}
	if !slices.Equal(client.calls, want) {
		t.Fatalf("calls = %v, want %v", client.calls, want)
	}
	stepID := activationID("project-1", "run-1", "", pb.ActivationKind_ACTIVATION_KIND_STEP, "step:draft:0")
	for _, complete := range client.completes {
		if complete.GetActivationId() == stepID {
			t.Fatalf("the step settled with a classic call: %v", complete)
		}
	}
	settled := client.writes[1].GetRuns()[0].GetWrites()[0]
	if settled.GetAttempt() != 1 || settled.GetCompleted() == nil {
		t.Fatalf("step write = %v", settled)
	}
}

// When the late begin records nothing, the step is begun with the classic
// call before the child, and its outcome settles under that begin's fence.
func TestStepWriteBeginsTheStepClassicallyForAChildWhenTheLateBeginRecordsNothing(t *testing.T) {
	answer := func(outcome pb.ActivationWriteOutcome) func(*pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		return func(request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
			run := request.GetRuns()[0]
			result := &pb.ActivationWriteResult{Outcome: outcome, Attempt: 1}
			switch outcome {
			case pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_DECIDED:
				result.Decision = &pb.BeginActivationResponse{Outcome: pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE, Attempt: 1}
			case pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_REFUSED:
				result.Error = &pb.ActivationErrorDetail{Code: pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_STALE_AUTHORITY, Message: "lease moved"}
			}
			return &pb.WriteActivationsResponse{Runs: []*pb.RunActivationWriteResults{{RunId: run.GetRunId(), Writes: []*pb.ActivationWriteResult{result}}}}, nil
		}
	}
	for name, lateBegin := range map[string]func(*pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error){
		"unsupported": answer(pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_UNSUPPORTED),
		"decided":     answer(pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_DECIDED),
		"refused":     answer(pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_REFUSED),
		"error": func(*pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
			return nil, status.Error(codes.PermissionDenied, "no")
		},
	} {
		t.Run(name, func(t *testing.T) {
			captureActivationWritesLog(t)
			client := newParentCheckingClient()
			client.lateBegin = lateBegin
			ctx := newWritesTestContext(client, "run-1", true)
			out, ran, err := runHandoffInStep(t, ctx)
			if err != nil || out.Response != "handled" || ran != 1 {
				t.Fatalf("step = %+v, %v after %d runs", out, err, ran)
			}
			if len(client.refused) != 0 {
				t.Fatalf("child begins refused under parents %v", client.refused)
			}
			want := []string{
				"late-begin",
				"begin " + pb.ActivationKind_ACTIVATION_KIND_STEP.String(),
				"begin " + pb.ActivationKind_ACTIVATION_KIND_CHILD.String(),
			}
			if !slices.Equal(client.calls, want) {
				t.Fatalf("calls = %v, want %v", client.calls, want)
			}
			stepID := activationID("project-1", "run-1", "", pb.ActivationKind_ACTIVATION_KIND_STEP, "step:draft:0")
			var settled *pb.CompleteActivationRequest
			for _, complete := range client.completes {
				if complete.GetActivationId() == stepID {
					settled = complete
				}
			}
			if settled == nil || settled.GetAttempt() != 1 || string(settled.GetFenceToken()) != "fence-1" {
				t.Fatalf("step completion = %v, want attempt 1 under the classic begin's fence", settled)
			}
		})
	}
}

// Without step writes, a handoff inside a step works as before.
func TestClassicStepRunsAChildWithoutAWrite(t *testing.T) {
	client := newParentCheckingClient()
	ctx := newWritesTestContext(client, "run-1", false)
	if _, _, err := runHandoffInStep(t, ctx); err != nil || len(client.refused) != 0 {
		t.Fatalf("classic: err=%v refused=%v", err, client.refused)
	}
	if writes, _, _ := client.counts(); writes != 0 {
		t.Fatalf("writes = %d, want none", writes)
	}
}

// lateBeginRecordsNothing answers a late begin REFUSED, so a child needs the
// step begun with the classic call, and answers an outcome with outcome.
func lateBeginRecordsNothing(outcome func(int, *pb.RunActivationWrites, *pb.ActivationWrite) *pb.ActivationWriteResult) func(int, *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
	return answerWrites(func(call int, run *pb.RunActivationWrites, write *pb.ActivationWrite) *pb.ActivationWriteResult {
		if write.GetOutcome() == nil {
			return &pb.ActivationWriteResult{
				Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_REFUSED,
				Attempt: write.GetAttempt(),
				Error:   &pb.ActivationErrorDetail{Code: pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_STALE_AUTHORITY, Message: "lease moved"},
			}
		}
		return outcome(call, run, write)
	})
}

// firstStepBeginFails fails the first classic begin of a step.
type firstStepBeginFails struct {
	*writesEngineClient
	failed atomic.Bool
}

func (c *firstStepBeginFails) BeginActivation(ctx context.Context, request *pb.BeginActivationRequest, opts ...grpc.CallOption) (*pb.BeginActivationResponse, error) {
	if request.GetKind() == pb.ActivationKind_ACTIVATION_KIND_STEP && c.failed.CompareAndSwap(false, true) {
		return nil, status.Error(codes.PermissionDenied, "not yet")
	}
	return c.writesEngineClient.BeginActivation(ctx, request, opts...)
}

// A classic begin taken for a child that failed is taken again for the next
// child, not counted as done.
func TestStepWriteBeginsTheStepAgainForAChildAfterAFailedBegin(t *testing.T) {
	inner := &writesEngineClient{}
	inner.answer = lateBeginRecordsNothing(func(int, *pb.RunActivationWrites, *pb.ActivationWrite) *pb.ActivationWriteResult {
		t.Error("the step's outcome went as a write, not under the classic begin")
		return &pb.ActivationWriteResult{}
	})
	client := &firstStepBeginFails{writesEngineClient: inner}
	ctx := newWritesTestContext(client, "run-1", true)
	stepID := stepActivationID("run-1", "step:draft:0")
	out, err := Step(ctx, "draft", func(sctx *Context) (string, error) {
		if err := sctx.shared.recordStartBeforeChild(sctx, stepID); err == nil {
			t.Error("the first child's begin of the step must fail")
		}
		if err := sctx.shared.recordStartBeforeChild(sctx, stepID); err != nil {
			t.Errorf("second child: %v", err)
		}
		if _, begins, _ := inner.counts(); begins != 1 {
			t.Errorf("begins = %d after the second child, want the step begun again", begins)
		}
		return "drafted", nil
	})
	if err != nil || out != "drafted" {
		t.Fatalf("step = %q, %v", out, err)
	}
	if _, _, completes := inner.counts(); completes != 1 || string(inner.completes[0].GetFenceToken()) != "fence-1" {
		t.Fatalf("completions = %v, want the step settled under the classic begin", inner.completes)
	}
}

// Only an EXECUTE begin admits the step for a child to settle under. Any
// other answer says the step has a recorded state, which its outcome write
// then gets; here the step had a result recorded, which it returns.
func TestStepWriteKeepsOnlyAnExecuteBeginForAChild(t *testing.T) {
	captureActivationWritesLog(t)
	client := &writesEngineClient{
		answer: lateBeginRecordsNothing(decidedResult(&pb.BeginActivationResponse{
			Outcome:      pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY,
			Attempt:      1,
			ReplayResult: inlineActivationPayload([]byte(`"recorded"`)),
		})),
		beginAnswer: func(request *pb.BeginActivationRequest) *pb.BeginActivationResponse {
			return &pb.BeginActivationResponse{
				Outcome:      pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY,
				ActivationId: stepActivationID(request.GetRunId(), request.GetStableKey()),
				Attempt:      1,
				FenceToken:   []byte("fence-1"),
				ReplayResult: inlineActivationPayload([]byte(`"recorded"`)),
			}
		},
	}
	ctx := newWritesTestContext(client, "run-1", true)
	out, err := Step(ctx, "draft", func(sctx *Context) (string, error) {
		return "drafted", sctx.shared.recordStartBeforeChild(sctx, stepActivationID("run-1", "step:draft:0"))
	})
	if err != nil || out != "recorded" {
		t.Fatalf("step = %q, %v; want the recorded result", out, err)
	}
	if writes, begins, completes := client.counts(); writes != 2 || begins != 1 || completes != 0 {
		t.Fatalf("calls: writes=%d begins=%d completes=%d; want nothing completed under the REPLAY begin", writes, begins, completes)
	}
}

// A late begin taken for a child and answered DECIDED turns step writes off
// for the invocation: the next step uses the classic calls.
func TestStepWriteChildAfterADecidedLateBeginTurnsWritesOff(t *testing.T) {
	logged := captureActivationWritesLog(t)
	client := newParentCheckingClient()
	client.lateBegin = func(request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		return answerWrites(decidedResult(&pb.BeginActivationResponse{Outcome: pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE, Attempt: 1}))(0, request)
	}
	ctx := newWritesTestContext(client, "run-1", true)
	if out, ran, err := runHandoffInStep(t, ctx); err != nil || out.Response != "handled" || ran != 1 {
		t.Fatalf("step = %+v, %v after %d runs", out, err, ran)
	}
	if !ctx.shared.activationWritesStopped() {
		t.Fatal("step writes are still on after a DECIDED late begin")
	}
	writesBefore, beginsBefore, _ := client.counts()
	if _, err := Step(ctx, "next", func(*Context) (string, error) { return "next", nil }); err != nil {
		t.Fatalf("next step: %v", err)
	}
	if writes, begins, _ := client.counts(); writes != writesBefore || begins != beginsBefore+1 {
		t.Fatalf("next step: writes %d->%d begins %d->%d, want one classic begin", writesBefore, writes, beginsBefore, begins)
	}
	if got := logged(); !strings.HasPrefix(got, "[INFO] ") || strings.Count(got, "\n") != 1 || !strings.Contains(got, "DECIDED") {
		t.Fatalf("log = %q, want one INFO line", got)
	}
}

// A model call inside a written step needs no active parent, so it doesn't
// record the step's start early: the step is still one write.
func TestStepWriteModelCallDoesNotRecordTheStartEarly(t *testing.T) {
	client := newParentCheckingClient()
	ctx := newWritesTestContext(client, "run-1", true)
	agent, err := NewAgent("writer", WithAgentModel(&activationAwareModel{response: GenerateResponse{Content: "written"}}))
	if err != nil {
		t.Fatal(err)
	}
	out, err := Step(ctx, "draft", func(sctx *Context) (AgentResult, error) {
		return agent.Run(sctx, AgentInput{Message: "start"})
	})
	if err != nil || out.Response != "written" {
		t.Fatalf("step = %+v, %v", out, err)
	}
	if want := []string{"write"}; !slices.Equal(client.calls, want) {
		t.Fatalf("calls = %v, want %v", client.calls, want)
	}
}

// When the step's start can't be recorded for a specialist, the coordinator
// stops, as it does when the specialist's own begin fails. The model must not
// be told an error that a resumed run may not see.
func TestStepWriteStopsACoordinatorWhenTheStepCannotStartForASpecialist(t *testing.T) {
	inner := &writesEngineClient{}
	inner.answer = lateBeginRecordsNothing(func(_ int, _ *pb.RunActivationWrites, write *pb.ActivationWrite) *pb.ActivationWriteResult {
		if write.GetCompleted() != nil {
			t.Error("the step was recorded as completed")
		}
		return &pb.ActivationWriteResult{
			Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_WRITTEN,
			Attempt: write.GetAttempt(),
			Status:  pb.ActivationStatus_ACTIVATION_STATUS_FAILED,
		}
	})
	ctx := newWritesTestContext(&firstStepBeginFails{writesEngineClient: inner}, "run-1", true)
	specialistLM := &specialistModel{}
	specialist, err := NewAgent("geo", WithAgentModel(specialistLM))
	if err != nil {
		t.Fatal(err)
	}
	model := &consultOnceModel{}
	coordinator, err := NewAgent("coordinator", WithAgentModel(model), WithAgentTools(specialist.AsTool()))
	if err != nil {
		t.Fatal(err)
	}
	_, err = Step(ctx, "draft", func(sctx *Context) (AgentResult, error) {
		return coordinator.Run(sctx, AgentInput{Message: "go"})
	})
	if err == nil {
		t.Error("the step succeeded without a recorded start for its specialist")
	}
	if len(model.told) != 0 {
		t.Errorf("the model was told %q", model.told)
	}
	if len(specialistLM.asked) != 0 {
		t.Error("the specialist ran")
	}
}
