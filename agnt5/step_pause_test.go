package agnt5

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// pausingRuntime keeps activations as the runtime does: a timer stays
// suspended once it has fired, a finished one replays, and a finished one's
// result can be read by its key alone.
type pausingRuntime struct {
	recordingActivationWriter
	mu       sync.Mutex
	statuses map[string]pb.ActivationStatus
	attempts map[string]uint32
	keys     map[string]string
	outputs  map[string][]byte
	results  map[string][]byte
	failures map[string]*pb.FailActivationRequest
	// inputs has what each model call and child agent was begun with.
	inputs map[string]string
}

func newPausingRuntime() *pausingRuntime {
	return &pausingRuntime{
		statuses: map[string]pb.ActivationStatus{}, attempts: map[string]uint32{}, keys: map[string]string{},
		outputs: map[string][]byte{}, results: map[string][]byte{}, failures: map[string]*pb.FailActivationRequest{},
		inputs: map[string]string{},
	}
}

func (r *pausingRuntime) BeginActivation(_ context.Context, request *pb.BeginActivationRequest) (*pb.BeginActivationResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	id := activationID(request.GetProjectId(), request.GetRunId(), request.GetParentActivationId(), request.GetKind(), request.GetStableKey())
	response := &pb.BeginActivationResponse{ActivationId: id, Attempt: r.attempts[id]}
	if kind := request.GetKind(); kind == pb.ActivationKind_ACTIVATION_KIND_MODEL || kind == pb.ActivationKind_ACTIVATION_KIND_CHILD {
		input := string(request.GetInputDigest())
		if before, begun := r.inputs[id]; begun && before != input {
			response.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CONFLICT
			return response, nil
		}
		r.inputs[id] = input
	}
	switch r.statuses[id] {
	case pb.ActivationStatus_ACTIVATION_STATUS_UNSPECIFIED, pb.ActivationStatus_ACTIVATION_STATUS_RETRY_READY:
		r.attempts[id]++
		r.keys[id] = request.GetStableKey()
		r.statuses[id] = pb.ActivationStatus_ACTIVATION_STATUS_ACTIVE
		response.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE
		response.Attempt, response.FenceToken = r.attempts[id], []byte("fence")
	case pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED:
		response.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY
		response.ReplayResult = inlineActivationPayload(r.outputs[id])
	case pb.ActivationStatus_ACTIVATION_STATUS_FAILED:
		response.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_UNKNOWN_OUTCOME
		response.UnknownOutcome = &pb.ActivationUnknownOutcomeReceipt{ErrorCode: r.failures[id].GetErrorCode(), ErrorData: r.failures[id].GetErrorData()}
	default:
		response.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_WAIT
	}
	return response, nil
}

func (r *pausingRuntime) CompleteActivation(_ context.Context, request *pb.CompleteActivationRequest) (*pb.CompleteActivationResponse, error) {
	data, err := inlineActivationBytes(request.GetOutput())
	if err != nil {
		return nil, err
	}
	r.finish(request.GetActivationId(), data)
	return &pb.CompleteActivationResponse{Accepted: true, ActivationId: request.GetActivationId(), Attempt: request.GetAttempt()}, nil
}

func (r *pausingRuntime) finish(id string, output []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.statuses[id] = pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED
	r.outputs[id], r.results[r.keys[id]] = output, output
}

func (r *pausingRuntime) FailActivation(_ context.Context, request *pb.FailActivationRequest) (*pb.FailActivationResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	status := pb.ActivationStatus_ACTIVATION_STATUS_FAILED
	if request.GetRetryable() {
		status = pb.ActivationStatus_ACTIVATION_STATUS_RETRY_READY
	}
	r.statuses[request.GetActivationId()], r.failures[request.GetActivationId()] = status, request
	return &pb.FailActivationResponse{Accepted: true, ActivationId: request.GetActivationId(), Attempt: request.GetAttempt(), Status: status}, nil
}

func (r *pausingRuntime) FindByStepKey(_ context.Context, request *pb.FindByStepKeyRequest) (*pb.FindByStepKeyResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	data, ok := r.results[request.GetStepKey()]
	return &pb.FindByStepKeyResponse{Found: ok, Record: &pb.Record{StepKey: request.GetStepKey(), Data: data}}, nil
}

// releaseOpen makes every activation the last dispatch left open ready to run
// again, as the runtime does when a run pauses or its worker is gone.
func (r *pausingRuntime) releaseOpen() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, status := range r.statuses {
		if status == pb.ActivationStatus_ACTIVATION_STATUS_ACTIVE {
			r.statuses[id] = pb.ActivationStatus_ACTIVATION_STATUS_RETRY_READY
		}
	}
}

// before records what an earlier SDK version left in the runtime.
func (r *pausingRuntime) before(parentID, key string, kind pb.ActivationKind, status pb.ActivationStatus, output string) string {
	id := activationID("project-1", "run-1", parentID, kind, key)
	r.keys[id], r.attempts[id], r.statuses[id] = key, 1, status
	if status == pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED {
		r.finish(id, []byte(output))
	}
	return id
}

// pausingRun drives one run through its pauses and notes what it did.
type pausingRun struct {
	runtime  *pausingRuntime
	metadata map[string]string
	// kept is what the runtime has of the run. Each pause adds to it, so after a
	// timer it still has what the last question's pause saved, and after an answer
	// the continuation of the last timer.
	kept map[string]string
	// keepsAnswer is a runtime that still sends the last answer after a timer.
	keepsAnswer bool
	attempt     int
	log         []string
	// unhashed is a worker whose artifact hash isn't configured, so the run
	// may have begun on a version that then used no durable steps.
	unhashed bool
	// writes records a step with one write on the run's first dispatch.
	writes bool
	// startsRefused is how many starts of a step the runtime can't record on their own.
	startsRefused int
	onStart       func()
}

// workerCrash ends a dispatch as the loss of its worker does.
type workerCrash struct{}

// oneWriteRuntime also takes a step as one write after the step has run.
type oneWriteRuntime struct {
	*pausingRuntime
	startsRefused *int
	// refusing has the step whose start was refused, and so is sent once more.
	refusing *string
	// onStart runs before a start is recorded on its own.
	onStart func()
}

func (r oneWriteRuntime) BeginActivation(ctx context.Context, request *pb.BeginActivationRequest) (*pb.BeginActivationResponse, error) {
	if key := request.GetParentActivationId() + request.GetStableKey(); key == *r.refusing {
		*r.startsRefused--
		*r.refusing = ""
		return nil, activationRPCError(ctx, "BeginActivation", status.Error(codes.PermissionDenied, "not yet"))
	}
	return r.pausingRuntime.BeginActivation(ctx, request)
}

func (r oneWriteRuntime) activationWritesAvailable() bool { return true }

func (r oneWriteRuntime) queueActivationWrite(ctx context.Context, target activationWriteTarget, write *pb.ActivationWrite) activationWriteWait {
	result, err := r.WriteActivation(ctx, target, write)
	return func() (*pb.ActivationWriteResult, error) { return result, err }
}

func (r oneWriteRuntime) WriteActivation(ctx context.Context, target activationWriteTarget, write *pb.ActivationWrite) (*pb.ActivationWriteResult, error) {
	request := write.GetBegin()
	if *r.startsRefused > 0 && write.GetOutcome() == nil {
		*r.refusing = request.GetParentActivationId() + request.GetStableKey()
		return &pb.ActivationWriteResult{Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_REFUSED, Attempt: write.GetAttempt()}, nil
	}
	if r.onStart != nil && write.GetOutcome() == nil {
		r.onStart()
	}
	id := activationID(target.ProjectID, target.RunID, request.GetParentActivationId(), request.GetKind(), request.GetStableKey())
	r.mu.Lock()
	state, attempt := r.statuses[id], r.attempts[id]
	r.mu.Unlock()
	if state != pb.ActivationStatus_ACTIVATION_STATUS_ACTIVE {
		begin, err := r.pausingRuntime.BeginActivation(ctx, request)
		if err != nil {
			return nil, err
		}
		attempt = begin.GetAttempt()
		if begin.GetOutcome() != pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE || attempt != write.GetAttempt() {
			return &pb.ActivationWriteResult{Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_DECIDED, Decision: begin}, nil
		}
	}
	result := &pb.ActivationWriteResult{
		Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_WRITTEN, ActivationId: id, Attempt: attempt,
		FenceToken: []byte("fence"), Status: pb.ActivationStatus_ACTIVATION_STATUS_ACTIVE,
	}
	if completed := write.GetCompleted(); completed != nil {
		completed.ActivationId = id
		if _, err := r.CompleteActivation(ctx, completed); err != nil {
			return nil, err
		}
		result.Status = pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED
	}
	if failed := write.GetFailed(); failed != nil {
		failed.ActivationId = id
		response, err := r.FailActivation(ctx, failed)
		if err != nil {
			return nil, err
		}
		result.Status = response.GetStatus()
	}
	return result, nil
}

func newPausingRun() *pausingRun {
	return &pausingRun{runtime: newPausingRuntime(), metadata: map[string]string{}, kept: map[string]string{}}
}

func (r *pausingRun) step(ctx *Context, name string) error {
	_, err := Step(ctx, name, func(*Context) (string, error) { r.log = append(r.log, name); return name, nil })
	return err
}

// dispatch runs the workflow until it ends or pauses.
func (r *pausingRun) dispatch(t *testing.T, workflow func(*Context) error) (paused bool, err error) {
	t.Helper()
	metadata := newActivationTestContext(nil).invocation.Metadata
	maps.Copy(r.kept, r.metadata)
	if _, answered := r.metadata["user_response"]; !answered && !r.keepsAnswer {
		delete(r.kept, "user_response")
	}
	maps.Copy(metadata, r.kept)
	metadata[durableSuspensionV1Capability], metadata[resumeStateByReferenceV1Capability] = "true", "true"
	invocation := Invocation{
		ID: "invocation-1", RunID: "run-1", ComponentName: "workflow", ComponentType: ComponentTypeWorkflow,
		LeaseID: "lease-1", Attempt: r.attempt, Metadata: mergeDurableContinuation(metadata),
	}
	invocation.mayHaveCheckpoints = r.unhashed && invocation.continued()
	var writer stepCheckpointWriter = r.runtime
	if r.writes && len(r.runtime.statuses) == 0 {
		invocation.Metadata[activationWritesV1Capability] = "true"
		writer = oneWriteRuntime{r.runtime, &r.startsRefused, new(string), r.onStart}
	}
	ctx := newContext(context.Background(), invocation, writer, "project-1")
	invocation.Metadata = mergeDurableContinuation(r.metadata)
	newest := newContext(context.Background(), invocation, writer, "project-1")
	if got, want := ctx.userResponsesJSON()+ctx.completedStepsJSON(), newest.userResponsesJSON()+newest.completedStepsJSON(); got != want {
		t.Errorf("the run goes on from %s, but its last pause saved %s", got, want)
	}
	crashed := func() (crashed bool) {
		defer func() {
			if cause := recover(); cause != nil {
				if _, crashed = cause.(workerCrash); !crashed {
					panic(cause)
				}
			}
		}()
		err = workflow(ctx)
		return false
	}()
	r.runtime.releaseOpen()
	if crashed {
		return true, nil
	}
	var suspended *durableSleepSuspensionError
	if !errors.As(err, &suspended) {
		return false, err
	}
	timer := suspended.suspension
	r.log = append(r.log, fmt.Sprintf("wait %s", time.Duration(timer.GetDelayMs())*time.Millisecond))
	r.runtime.statuses[timer.GetActivationId()] = pb.ActivationStatus_ACTIVATION_STATUS_SUSPENDED
	r.metadata = map[string]string{
		"timer_key": timer.GetTimerKey(), "activation_id": timer.GetActivationId(),
		"continuation_b64": base64.RawURLEncoding.EncodeToString(timer.GetContinuation()),
	}
	return true, nil
}

func (r *pausingRun) finish(t *testing.T, workflow func(*Context) error) error {
	t.Helper()
	for range 20 {
		if paused, err := r.dispatch(t, workflow); !paused {
			return err
		}
	}
	t.Fatalf("the run never ended: %v", r.log)
	return nil
}

func (r *pausingRun) want(t *testing.T, log ...string) {
	t.Helper()
	if !slices.Equal(r.log, log) {
		t.Fatalf("the run did %q, want %q", r.log, log)
	}
}

// pausingStep runs a step that pauses between two others of its own.
type pausingStep func(r *pausingRun, ctx *Context, name string, pauses ...time.Duration) error

func (r *pausingRun) body(name string, pauses []time.Duration) func(*Context) (string, error) {
	return func(ctx *Context) (string, error) {
		for _, pause := range pauses {
			if err := ctx.Sleep(pause); err != nil {
				return "", fmt.Errorf("in %s: %w", name, err)
			}
		}
		r.log = append(r.log, name)
		return name, nil
	}
}

var pausingSteps = map[string]pausingStep{
	"Step": func(r *pausingRun, ctx *Context, name string, pauses ...time.Duration) error {
		_, err := Step(ctx, name, r.body(name, pauses))
		return err
	},
	"NewStep": func(r *pausingRun, ctx *Context, name string, pauses ...time.Duration) error {
		body := r.body(name, pauses)
		declared, err := NewStep(name, func(ctx *Context, _ string) (string, error) { return body(ctx) })
		if err != nil {
			return err
		}
		_, err = declared.Execute(ctx, name, name)
		return err
	},
}

func TestAPauseInsideAStepIsNotTheStepsFailure(t *testing.T) {
	for name, pause := range map[string]func(*Context) error{
		"sleep":      func(ctx *Context) error { return ctx.Sleep(time.Minute) },
		"user input": func(ctx *Context) error { _, err := ctx.AskUser(UserInputRequest{Prompt: "Ship it?"}); return err },
	} {
		for how, step := range map[string]func(*Context, func(*Context) (string, error)) error{
			"Step": func(ctx *Context, fn func(*Context) (string, error)) error {
				_, err := Step(ctx, "outer", fn)
				return err
			},
			"StepWithKey": func(ctx *Context, fn func(*Context) (string, error)) error {
				_, err := StepWithKey(ctx, "outer", "k", fn)
				return err
			},
		} {
			t.Run(name+" in "+how, func(t *testing.T) {
				writer := &recordingActivationWriter{}
				ctx := newActivationTestContext(writer)
				ctx.invocation.Metadata[durableSuspensionV1Capability] = "true"

				err := step(ctx, func(ctx *Context) (string, error) { return "", pause(ctx) })

				var suspended *durableSleepSuspensionError
				if !errors.As(err, &suspended) && !IsWaitingForUserInput(err) {
					t.Fatalf("error = %v, want the pause", err)
				}
				if len(writer.failRequests)+len(writer.completeRequests) != 0 {
					t.Fatalf("the pause ended the step: %v %v", writer.failRequests, writer.completeRequests)
				}
			})
		}
	}
}

func TestAnErrorBesideAPauseStillFailsAStep(t *testing.T) {
	writer := &recordingActivationWriter{}
	ctx := newActivationTestContext(writer)
	if _, err := Step(ctx, "outer", func(*Context) (string, error) { return "", errors.New("declined") }); err == nil {
		t.Fatal("the step succeeded")
	}
	if len(writer.failRequests) != 1 {
		t.Fatalf("failures = %v, want the step's own", writer.failRequests)
	}
}

func TestPausesInsideAStepDoNotShiftTheWorkflows(t *testing.T) {
	for how, outer := range pausingSteps {
		t.Run(how, func(t *testing.T) {
			run := newPausingRun()
			err := run.finish(t, func(ctx *Context) error {
				if err := outer(run, ctx, "outer", time.Second, 2*time.Second); err != nil {
					return err
				}
				for i, name := range []string{"a", "b"} {
					if err := ctx.Sleep(time.Duration(i+3) * time.Second); err != nil {
						return err
					}
					if err := run.step(ctx, name); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			run.want(t, "wait 1s", "wait 2s", "outer", "wait 3s", "a", "wait 4s", "b")
		})
	}
}

// A key given to WithSleepKey can come from a caller, who may know the key of a
// step's unnamed pause.
func TestASleepKeyCantNameAStepsUnnamedPause(t *testing.T) {
	for how, outer := range pausingSteps {
		t.Run(how, func(t *testing.T) {
			run, unnamed := newPausingRun(), ""
			err := run.finish(t, func(ctx *Context) error {
				err := outer(run, ctx, "outer", time.Second)
				if unnamed == "" {
					var suspended *durableSleepSuspensionError
					if errors.As(err, &suspended) {
						unnamed = suspended.suspension.GetTimerKey()
					}
				}
				if err != nil {
					return err
				}
				_, afterPrefix, _ := strings.Cut(unnamed, ":")
				for i, key := range []string{unnamed, afterPrefix} {
					if err := ctx.Sleep(time.Duration(i+2)*time.Second, WithSleepKey(key)); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			run.want(t, "wait 1s", "outer", "wait 2s", "wait 3s")
		})
	}
}

func TestEachRepeatedStepWaitsForItsOwnPause(t *testing.T) {
	for how, outer := range pausingSteps {
		t.Run(how, func(t *testing.T) {
			run := newPausingRun()
			err := run.finish(t, func(ctx *Context) error {
				for i := range 3 {
					if err := outer(run, ctx, fmt.Sprintf("poll-%d", i), time.Second); err != nil {
						return err
					}
				}
				return ctx.Sleep(5 * time.Second)
			})
			if err != nil {
				t.Fatal(err)
			}
			run.want(t, "wait 1s", "poll-0", "wait 1s", "poll-1", "wait 1s", "poll-2", "wait 5s")
		})
	}
}

// A run that began on an earlier version, which numbered unnamed pauses across
// the whole run and remembered the finished ones by that number alone.
func TestARunPausedByAnEarlierVersionKeepsItsPauses(t *testing.T) {
	const (
		suspended = pb.ActivationStatus_ACTIVATION_STATUS_SUSPENDED
		completed = pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED
		ready     = pb.ActivationStatus_ACTIVATION_STATUS_RETRY_READY
		timer     = pb.ActivationKind_ACTIVATION_KIND_TIMER
		step      = pb.ActivationKind_ACTIVATION_KIND_STEP
	)
	resumed := func(run *pausingRun, key, id string, finished ...string) {
		steps := map[string]any{}
		for _, key := range finished {
			steps[key] = nil
		}
		continuation, _ := json.Marshal(map[string]any{"completed_steps": steps})
		run.metadata = map[string]string{
			"timer_key": key, "activation_id": id,
			"continuation_b64": base64.RawURLEncoding.EncodeToString(continuation),
		}
	}
	outerThenTwo := func(run *pausingRun) func(*Context) error {
		return func(ctx *Context) error {
			if err := pausingSteps["NewStep"](run, ctx, "outer", time.Second); err != nil {
				return err
			}
			for i, name := range []string{"a", "b"} {
				if err := ctx.Sleep(time.Duration(i+3) * time.Second); err != nil {
					return err
				}
				if err := run.step(ctx, name); err != nil {
					return err
				}
			}
			return nil
		}
	}
	outerPausesTwice := func(run *pausingRun) func(*Context) error {
		return func(ctx *Context) error {
			if err := pausingSteps["NewStep"](run, ctx, "outer", time.Second, 2*time.Second); err != nil {
				return err
			}
			if err := ctx.Sleep(3 * time.Second); err != nil {
				return err
			}
			return run.step(ctx, "a")
		}
	}
	twoThenOuter := func(run *pausingRun) func(*Context) error {
		return func(ctx *Context) error {
			for i, name := range []string{"a", "b"} {
				if err := ctx.Sleep(time.Duration(i+3) * time.Second); err != nil {
					return err
				}
				if err := run.step(ctx, name); err != nil {
					return err
				}
			}
			if err := pausingSteps["NewStep"](run, ctx, "outer", time.Second); err != nil {
				return err
			}
			return ctx.Sleep(6 * time.Second)
		}
	}
	for _, tc := range []struct {
		name     string
		workflow func(*pausingRun) func(*Context) error
		history  func(*pausingRun)
		want     []string
	}{
		{"paused inside the step", outerThenTwo, func(run *pausingRun) {
			outer := run.runtime.before("", "step:outer:outer", step, ready, "")
			resumed(run, "sleep:0", run.runtime.before(outer, "sleep:0", timer, suspended, ""))
		}, []string{"outer", "wait 3s", "a", "wait 4s", "b"}},
		{"paused inside the step, after a pause that ran in the worker", outerPausesTwice, func(run *pausingRun) {
			outer := run.runtime.before("", "step:outer:outer", step, ready, "")
			run.runtime.before(outer, "sleep:0", timer, completed, "null")
			resumed(run, "sleep:1", run.runtime.before(outer, "sleep:1", timer, suspended, ""))
		}, []string{"outer", "wait 3s", "a"}},
		{"crashed inside the step, after a pause that ran in the worker", outerPausesTwice, func(run *pausingRun) {
			outer := run.runtime.before("", "step:outer:outer", step, ready, "")
			run.runtime.before(outer, "sleep:0", timer, completed, "null")
			run.attempt = 1
		}, []string{"wait 2s", "outer", "wait 3s", "a"}},
		{"paused after the step", outerThenTwo, func(run *pausingRun) {
			outer := run.runtime.before("", "step:outer:outer", step, completed, `"outer"`)
			run.runtime.before(outer, "sleep:0", timer, suspended, "")
			resumed(run, "sleep:1", run.runtime.before("", "sleep:1", timer, suspended, ""), "sleep:0")
		}, []string{"a", "wait 4s", "b"}},
		{"paused after the step, whose pause ran in the worker", outerThenTwo, func(run *pausingRun) {
			outer := run.runtime.before("", "step:outer:outer", step, completed, `"outer"`)
			run.runtime.before(outer, "sleep:0", timer, completed, "null")
			resumed(run, "sleep:1", run.runtime.before("", "sleep:1", timer, suspended, ""))
		}, []string{"a", "wait 4s", "b"}},
		{"crashed after a pause in the worker", outerThenTwo, func(run *pausingRun) {
			outer := run.runtime.before("", "step:outer:outer", step, completed, `"outer"`)
			run.runtime.before(outer, "sleep:0", timer, completed, "null")
			run.runtime.before("", "sleep:1", timer, completed, "null")
			run.attempt = 1
		}, []string{"a", "wait 4s", "b"}},
		{"paused between its own steps", twoThenOuter, func(run *pausingRun) {
			run.runtime.before("", "sleep:0", timer, suspended, "")
			run.runtime.before("", "step:a:0", step, completed, `"a"`)
			resumed(run, "sleep:1", run.runtime.before("", "sleep:1", timer, suspended, ""), "sleep:0")
		}, []string{"b", "wait 1s", "outer", "wait 6s"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := newPausingRun()
			tc.history(run)
			if err := run.finish(t, tc.workflow(run)); err != nil {
				t.Fatal(err)
			}
			run.want(t, tc.want...)
		})
	}
	// The first pause waited under two numbers, so nothing tells whether the
	// second one's wait is over.
	t.Run("waited twice for one pause", func(t *testing.T) {
		run := newPausingRun()
		outer := run.runtime.before("", "step:outer:outer", step, completed, `"outer"`)
		run.runtime.before(outer, "sleep:0", timer, completed, "null")
		run.runtime.before("", "sleep:1", timer, completed, "null")
		resumed(run, "sleep:0", run.runtime.before("", "sleep:0", timer, suspended, ""))
		if err := run.finish(t, outerThenTwo(run)); !errors.Is(err, ErrNondeterministicReplay) {
			t.Fatalf("error = %v after %q, want the run refused", err, run.log)
		}
		run.want(t)
	})
	// The mark a pause of a step leaves is in the runtime too, so a worker
	// that dies before the next pause saves it reads the run the same way.
	t.Run("crashed right after the upgrade", func(t *testing.T) {
		run := newPausingRun()
		outer := run.runtime.before("", "step:outer:outer", step, completed, `"outer"`)
		run.runtime.before(outer, "sleep:0", timer, suspended, "")
		resumed(run, "sleep:1", run.runtime.before("", "sleep:1", timer, suspended, ""), "sleep:0")
		crash := errors.New("the worker is gone")
		workflow := outerThenTwo(run)
		if _, err := run.dispatch(t, func(ctx *Context) error { _ = workflow(ctx); return crash }); !errors.Is(err, crash) {
			t.Fatal(err)
		}
		run.attempt = 1
		if err := run.finish(t, workflow); err != nil {
			t.Fatal(err)
		}
		run.want(t, "a", "wait 4s", "b")
	})
}

// The workflow's pause ran in the worker while a step had one of its own to
// come. A resumed run that reaches the step's first must not take the number
// from the workflow's.
func TestAPauseInsideAStepLeavesAWorkflowsFinishedOneAlone(t *testing.T) {
	for how, outer := range pausingSteps {
		t.Run(how, func(t *testing.T) {
			run := newPausingRun()
			run.runtime.before("", "sleep:0", pb.ActivationKind_ACTIVATION_KIND_TIMER, pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED, "null")
			run.attempt = 1
			err := run.finish(t, func(ctx *Context) error {
				inner := outer(run, ctx, "outer", time.Second)
				if err := ctx.Sleep(5 * time.Second); err != nil {
					return err
				}
				return inner
			})
			if err != nil {
				t.Fatal(err)
			}
			run.want(t, "wait 1s", "outer")
		})
	}
}
