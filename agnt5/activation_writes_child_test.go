package agnt5

import (
	"context"
	"slices"
	"sync"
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
			captureActivationWritesWarnings(t)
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
