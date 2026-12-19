package agnt5

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// answerWrites answers every write of a call with what result returns.
func answerWrites(result func(call int, run *pb.RunActivationWrites, write *pb.ActivationWrite) *pb.ActivationWriteResult) func(int, *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
	return func(call int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		response := &pb.WriteActivationsResponse{}
		for _, run := range request.GetRuns() {
			results := &pb.RunActivationWriteResults{RunId: run.GetRunId()}
			for _, write := range run.GetWrites() {
				results.Writes = append(results.Writes, result(call, run, write))
			}
			response.Runs = append(response.Runs, results)
		}
		return response, nil
	}
}

func stepActivationID(runID, stableKey string) string {
	return activationID("project-1", runID, "", pb.ActivationKind_ACTIVATION_KIND_STEP, stableKey)
}

func decidedResult(decision *pb.BeginActivationResponse) func(int, *pb.RunActivationWrites, *pb.ActivationWrite) *pb.ActivationWriteResult {
	return func(_ int, run *pb.RunActivationWrites, write *pb.ActivationWrite) *pb.ActivationWriteResult {
		id := stepActivationID(run.GetRunId(), write.GetBegin().GetStableKey())
		decision := proto.Clone(decision).(*pb.BeginActivationResponse)
		decision.ActivationId = id
		return &pb.ActivationWriteResult{
			Outcome:      pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_DECIDED,
			ActivationId: id,
			Attempt:      write.GetAttempt(),
			Decision:     decision,
		}
	}
}

func executeAt(attempt uint32, fence string) func(*pb.BeginActivationRequest) *pb.BeginActivationResponse {
	return func(request *pb.BeginActivationRequest) *pb.BeginActivationResponse {
		return &pb.BeginActivationResponse{
			Outcome:      pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE,
			ActivationId: stepActivationID(request.GetRunId(), request.GetStableKey()),
			Attempt:      attempt,
			FenceToken:   []byte(fence),
		}
	}
}

// attemptsSeen runs as a step body and notes the attempt each run was.
type attemptsSeen struct{ attempts []uint32 }

func (a *attemptsSeen) body(out string) func(*Context) (string, error) {
	return func(ctx *Context) (string, error) {
		execution, _ := ctx.Activation()
		a.attempts = append(a.attempts, execution.Attempt)
		return out, nil
	}
}

// A DECIDED EXECUTE records nothing for the attempt the worker ran; the step
// is begun with the classic call, and the body's result is recorded under
// that begin when it admits the attempt that ran.
func TestStepWriteDecidedExecuteKeepsTheResultForTheSameAttempt(t *testing.T) {
	warnings := captureActivationWritesWarnings(t)
	client := &writesEngineClient{
		answer:      answerWrites(decidedResult(&pb.BeginActivationResponse{Outcome: pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE, Attempt: 1})),
		beginAnswer: executeAt(1, "fence-1"),
	}
	ctx := newWritesTestContext(client, "run-1", true)
	seen := &attemptsSeen{}
	out, err := Step(ctx, "load", seen.body("loaded"))
	if err != nil || out != "loaded" || len(seen.attempts) != 1 {
		t.Fatalf("step = %q, %v after runs %v; want the body once", out, err, seen.attempts)
	}
	writes, begins, completes := client.counts()
	if writes != 1 || begins != 1 || completes != 1 {
		t.Fatalf("calls: writes=%d begins=%d completes=%d", writes, begins, completes)
	}
	complete := client.completes[0]
	payload, _ := inlineActivationBytes(complete.GetOutput())
	if complete.GetAttempt() != 1 || string(complete.GetFenceToken()) != "fence-1" || string(payload) != `"loaded"` {
		t.Fatalf("completion = %v", complete)
	}
	if got := warnings(); !strings.Contains(got, "DECIDED") || !strings.Contains(got, "run-1") || !strings.Contains(got, "step:load:0") {
		t.Fatalf("warnings = %q, want the DECIDED fallback named", got)
	}
}

// When the classic begin admits another attempt than the one the body ran
// as, the body runs again as that attempt.
func TestStepWriteDecidedExecuteAtAnotherAttemptRunsTheBodyAgain(t *testing.T) {
	captureActivationWritesWarnings(t)
	client := &writesEngineClient{
		answer:      answerWrites(decidedResult(&pb.BeginActivationResponse{Outcome: pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE, Attempt: 2})),
		beginAnswer: executeAt(2, "fence-2"),
	}
	ctx := newWritesTestContext(client, "run-1", true)
	seen := &attemptsSeen{}
	out, err := Step(ctx, "load", seen.body("loaded"))
	if err != nil || out != "loaded" || len(seen.attempts) != 2 || seen.attempts[0] != 1 || seen.attempts[1] != 2 {
		t.Fatalf("step = %q, %v after runs %v; want attempts 1 then 2", out, err, seen.attempts)
	}
	if _, _, completes := client.counts(); completes != 1 || client.completes[0].GetAttempt() != 2 || string(client.completes[0].GetFenceToken()) != "fence-2" {
		t.Fatalf("completions = %v", client.completes)
	}
}

// A DECIDED WAIT means the step runs elsewhere: the step returns contended
// and records nothing.
func TestStepWriteDecidedWaitIsContended(t *testing.T) {
	captureActivationWritesWarnings(t)
	client := &writesEngineClient{answer: answerWrites(decidedResult(&pb.BeginActivationResponse{
		Outcome: pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_WAIT,
		Attempt: 1,
		Wait:    &pb.ActivationWaitReceipt{Attempt: 1, ActiveWorkerSessionId: "session-2"},
	}))}
	ctx := newWritesTestContext(client, "run-1", true)
	seen := &attemptsSeen{}
	_, err := Step(ctx, "load", seen.body("loaded"))
	var activationErr *ActivationError
	if !errors.As(err, &activationErr) || activationErr.Code != ActivationErrorContended || activationErr.Attempt != 1 ||
		activationErr.ActivationID != stepActivationID("run-1", "step:load:0") {
		t.Fatalf("err = %v, want contended at attempt 1", err)
	}
	if len(seen.attempts) != 1 {
		t.Fatalf("body ran %v, want once", seen.attempts)
	}
	if writes, begins, completes := client.counts(); writes != 1 || begins != 0 || completes != 0 || len(client.fails) != 0 {
		t.Fatalf("calls: writes=%d begins=%d completes=%d fails=%d", writes, begins, completes, len(client.fails))
	}
}

// A REFUSED write returns the error the classic call would have.
func TestStepWriteRefusedReturnsTheRuntimesError(t *testing.T) {
	client := &writesEngineClient{answer: answerWrites(func(_ int, run *pb.RunActivationWrites, write *pb.ActivationWrite) *pb.ActivationWriteResult {
		return &pb.ActivationWriteResult{
			Outcome:      pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_REFUSED,
			ActivationId: stepActivationID(run.GetRunId(), write.GetBegin().GetStableKey()),
			Attempt:      write.GetAttempt(),
			Error:        &pb.ActivationErrorDetail{Code: pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_STALE_AUTHORITY, Message: "lease moved"},
		}
	})}
	ctx := newWritesTestContext(client, "run-1", true)
	seen := &attemptsSeen{}
	_, err := Step(ctx, "load", seen.body("loaded"))
	var activationErr *ActivationError
	if !errors.As(err, &activationErr) || activationErr.Code != ActivationErrorStaleAuthority || activationErr.Attempt != 1 ||
		activationErr.Message != "lease moved" || activationErr.ActivationID != stepActivationID("run-1", "step:load:0") {
		t.Fatalf("err = %v, want the stale authority refusal at attempt 1", err)
	}
	if len(seen.attempts) != 1 {
		t.Fatalf("body ran %v, want once", seen.attempts)
	}
	if writes, begins, completes := client.counts(); writes != 1 || begins != 0 || completes != 0 {
		t.Fatalf("calls: writes=%d begins=%d completes=%d", writes, begins, completes)
	}
}

// A write the runtime didn't try, after another of the run's writes was not
// taken, goes again unchanged.
func TestStepWriteNotAttemptedGoesAgain(t *testing.T) {
	client := &writesEngineClient{answer: func(call int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		if call == 0 {
			return answerWrites(func(int, *pb.RunActivationWrites, *pb.ActivationWrite) *pb.ActivationWriteResult {
				return &pb.ActivationWriteResult{Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_NOT_ATTEMPTED}
			})(call, request)
		}
		return writtenResponse(request, pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED), nil
	}}
	ctx := newWritesTestContext(client, "run-1", true)
	seen := &attemptsSeen{}
	out, err := Step(ctx, "load", seen.body("loaded"))
	if err != nil || out != "loaded" || len(seen.attempts) != 1 {
		t.Fatalf("step = %q, %v after runs %v", out, err, seen.attempts)
	}
	if writes, begins, _ := client.counts(); writes != 2 || begins != 0 {
		t.Fatalf("calls: writes=%d begins=%d", writes, begins)
	}
	first, _ := proto.MarshalOptions{Deterministic: true}.Marshal(client.writes[0])
	again, _ := proto.MarshalOptions{Deterministic: true}.Marshal(client.writes[1])
	if string(first) != string(again) || client.writes[1].GetRuns()[0].GetWrites()[0].GetAttempt() != 1 {
		t.Fatal("the write must go again with the same bytes, as attempt 1")
	}
}

// A write still undecided once its sends run out has an unknown outcome,
// and the error says which run and step, how many sends, why, and that it
// may have been written.
func TestStepWriteHasAnUnknownOutcomeOnceItsSendsRunOut(t *testing.T) {
	client := &writesEngineClient{answer: answerWrites(func(int, *pb.RunActivationWrites, *pb.ActivationWrite) *pb.ActivationWriteResult {
		return &pb.ActivationWriteResult{Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_RETRY, Message: "partition has no leader"}
	})}
	ctx := newWritesTestContext(client, "run-1", true)
	seen := &attemptsSeen{}
	_, err := Step(ctx, "load", seen.body("loaded"))
	var activationErr *ActivationError
	if !errors.As(err, &activationErr) || activationErr.Code != ActivationErrorUnknownOutcome || activationErr.Attempt != 1 ||
		activationErr.ActivationID != stepActivationID("run-1", "step:load:0") {
		t.Fatalf("err = %v, want an unknown outcome at attempt 1", err)
	}
	for _, want := range []string{"run run-1", `"step:load:0"`, "6 sends", "RETRY: partition has no leader", "may have been written"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("err = %q, want it to name %q", err, want)
		}
	}
	if len(seen.attempts) != 1 {
		t.Fatalf("body ran %v, want once", seen.attempts)
	}
	if writes, begins, completes := client.counts(); writes != activationRPCAttempts || begins != 0 || completes != 0 {
		t.Fatalf("calls: writes=%d begins=%d completes=%d", writes, begins, completes)
	}
}

// A send that got no answer may have been recorded. When the runtime then
// turns out not to take writes, the classic begin says what the step holds:
// a recorded result replays, without running the body again.
func TestStepWriteLandedThenUnimplementedReplaysTheRecordedResult(t *testing.T) {
	captureActivationWritesWarnings(t)
	client := &writesEngineClient{
		answer: func(call int, _ *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
			if call == 0 {
				return nil, status.Error(codes.Unavailable, "connection reset")
			}
			return nil, status.Error(codes.Unimplemented, "unknown method WriteActivations")
		},
		beginAnswer: func(request *pb.BeginActivationRequest) *pb.BeginActivationResponse {
			return &pb.BeginActivationResponse{
				Outcome:      pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY,
				ActivationId: stepActivationID(request.GetRunId(), request.GetStableKey()),
				Attempt:      1,
				ReplayResult: inlineActivationPayload([]byte(`"recorded"`)),
			}
		},
	}
	ctx := newWritesTestContext(client, "run-1", true)
	seen := &attemptsSeen{}
	out, err := Step(ctx, "load", seen.body("loaded"))
	if err != nil || out != "recorded" || len(seen.attempts) != 1 {
		t.Fatalf("step = %q, %v after runs %v; want the recorded result", out, err, seen.attempts)
	}
	if writes, begins, completes := client.counts(); writes != 2 || begins != 1 || completes != 0 {
		t.Fatalf("calls: writes=%d begins=%d completes=%d", writes, begins, completes)
	}
}

// A failed attempt whose write may have been recorded, then UNIMPLEMENTED:
// the classic begin admits the next attempt, so the body runs again as that
// attempt instead of recording the old failure under it.
func TestStepWriteLandedThenUnimplementedRunsTheAdmittedAttempt(t *testing.T) {
	captureActivationWritesWarnings(t)
	client := &writesEngineClient{
		answer: func(call int, _ *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
			if call == 0 {
				return nil, status.Error(codes.DeadlineExceeded, "write timed out")
			}
			return nil, status.Error(codes.Unimplemented, "unknown method WriteActivations")
		},
		beginAnswer: executeAt(2, "fence-2"),
	}
	ctx := newWritesTestContext(client, "run-1", true)
	plan, enabled, err := activationPlanForStep(ctx, "step:flaky:1", nil)
	if err != nil || !enabled {
		t.Fatalf("plan: %v %v", enabled, err)
	}
	var attempts []uint32
	out, err := runStepWithRetries(ctx, "flaky", "step:flaky:1", plan, true, func(scope context.Context, _ string) (int, error) {
		execution, _ := scope.(*Context).Activation()
		attempts = append(attempts, execution.Attempt)
		if len(attempts) == 1 {
			return 0, errors.New("transient")
		}
		return 7, nil
	}, &StepConfig{MaxAttempts: 3, InitialInterval: time.Millisecond, MaxInterval: time.Millisecond, Backoff: "constant"})
	if err != nil || out != 7 || len(attempts) != 2 || attempts[0] != 1 || attempts[1] != 2 {
		t.Fatalf("step = %d, %v after attempts %v; want 1 then 2", out, err, attempts)
	}
	if len(client.fails) != 0 || len(client.completes) != 1 || client.completes[0].GetAttempt() != 2 || string(client.completes[0].GetFenceToken()) != "fence-2" {
		t.Fatalf("fails=%v completes=%v, want attempt 2 completed under fence-2", client.fails, client.completes)
	}
}

// A late begin that may have landed, then UNIMPLEMENTED: the classic begin
// admits the step under the same attempt, so the body's result is kept.
func TestStepWriteLateBeginLandedThenUnimplementedKeepsTheResult(t *testing.T) {
	captureActivationWritesWarnings(t)
	fire := fakeLateBeginClock(t)
	client := &writesEngineClient{
		answer: func(call int, _ *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
			if call == 0 {
				return nil, status.Error(codes.Unavailable, "connection reset")
			}
			return nil, status.Error(codes.Unimplemented, "unknown method WriteActivations")
		},
		beginAnswer: executeAt(1, "late-fence"),
	}
	ctx := newWritesTestContext(client, "run-1", true)
	seen := &attemptsSeen{}
	release := make(chan struct{})
	done := make(chan error, 1)
	var out string
	go func() {
		var err error
		out, err = Step(ctx, "slow", func(sctx *Context) (string, error) {
			<-release
			return seen.body("done")(sctx)
		})
		done <- err
	}()
	fire()
	waitForWrites(t, func() bool { writes, _, _ := client.counts(); return writes == 2 })
	close(release)
	if err := <-done; err != nil || out != "done" || len(seen.attempts) != 1 {
		t.Fatalf("step = %q, %v after runs %v", out, err, seen.attempts)
	}
	if _, begins, completes := client.counts(); begins != 1 || completes != 1 || client.completes[0].GetAttempt() != 1 || string(client.completes[0].GetFenceToken()) != "late-fence" {
		t.Fatalf("begins=%d completes=%v", begins, client.completes)
	}
}
