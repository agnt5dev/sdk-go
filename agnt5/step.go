package agnt5

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"github.com/agnt5dev/sdk-go/internal/steperror"
)

// Step runs a named unit of work as a durable workflow step and memoizes its
// successful output when the worker is connected to an AGNT5 engine. Without
// an engine checkpoint writer it keeps local behavior: execute the function
// and emit step lifecycle events.
//
// To run a function handler as a step, call it from the closure:
//
//	receipt, err := agnt5.Step(ctx, "charge_payment", func(ctx *agnt5.Context) (Receipt, error) {
//		return ChargePayment(ctx, order)
//	})
//
// When name is a function registered with WithRetry, Step retries the closure
// with that policy. A retried attempt runs the whole closure again, including
// nested steps that are numbered by call order; give nested work an explicit
// key (StepWithKey) when it must not run twice. Values the closure captures
// are shared by every attempt, so do not change them before returning an error.
//
// When a run is replayed, a step that failed returns its error again, inside an
// *ActivationError. errors.Is then knows a sentinel by its type and text, because
// a sentinel is another value in each process. So give each sentinel that you
// check a text of its own.
func Step[T any](ctx *Context, name string, fn func(*Context) (T, error)) (T, error) {
	var zero T
	if fn == nil {
		return zero, ErrNilHandler
	}
	return runStep(ctx, name, "", nil, func(stepContext context.Context, stepCorrelationID string) (T, error) {
		return fn(stepScope(ctx, stepContext).withParentCorrelationID(stepCorrelationID))
	}, registeredRetryPolicy(ctx, name))
}

// StepWithKey runs a named durable step under an explicit stable key. Explicit
// keys are required for fan-out, parallel branches, reordered collections, and
// repeated same-name work where a sequential ordinal is not deterministic. It
// applies a registered retry policy the same way Step does.
func StepWithKey[T any](ctx *Context, name, key string, fn func(*Context) (T, error)) (T, error) {
	var zero T
	if fn == nil {
		return zero, ErrNilHandler
	}
	if strings.TrimSpace(key) == "" {
		return zero, newActivationError(ActivationErrorInvalidArgument, "explicit step key is required", "", 0, nil)
	}
	return runStep(ctx, name, key, nil, func(stepContext context.Context, stepCorrelationID string) (T, error) {
		return fn(stepScope(ctx, stepContext).withParentCorrelationID(stepCorrelationID))
	}, registeredRetryPolicy(ctx, name))
}

// stepScope returns the step-scoped Context handed to the step body when the
// runner produced one (durable activations scope nested work to the
// activation), falling back to the caller's Context otherwise.
func stepScope(ctx *Context, stepContext context.Context) *Context {
	if scoped, ok := stepContext.(*Context); ok && scoped != nil {
		return scoped
	}
	return ctx
}

func runStep[T any](ctx *Context, name, explicitKey string, input any, fn func(context.Context, string) (T, error), policies ...*StepConfig) (out T, err error) {
	var zero T
	var policy *StepConfig
	if len(policies) > 0 {
		policy = policies[0]
	}
	if ctx == nil {
		return zero, context.Canceled
	}
	if fn == nil {
		return zero, ErrNilHandler
	}
	if strings.TrimSpace(name) == "" {
		return zero, ErrInvalidStepName
	}
	ctx, finishTelemetry := ctx.startTelemetrySpan("workflow.step." + name)
	defer finishTelemetryScope(finishTelemetry, &err)
	stepKey := ""
	if explicitKey != "" {
		stepKey = "step:" + name + ":" + explicitKey
	} else {
		stepKey = ctx.nextStepKey(name)
	}
	plan, activationEnabled, err := activationPlanForStep(ctx, stepKey, input)
	if err != nil {
		return zero, err
	}
	plan.numbered = explicitKey == ""
	if policy != nil {
		return runStepWithRetries(ctx, name, stepKey, plan, activationEnabled, fn, policy)
	}
	if activationEnabled {
		return runActivatedStep(ctx, name, stepKey, plan, fn)
	}
	return runLegacyStep(ctx, name, stepKey, fn)
}

// registeredRetryPolicy returns the retry policy the named function was
// registered with (WithRetry, WithBackoff), or nil when it has none. The
// runtime applies that policy to a function run on its own; a workflow calls
// the handler in process, so the step has to apply it here or the first error
// fails the step.
func registeredRetryPolicy(ctx *Context, name string) *StepConfig {
	if ctx == nil || ctx.shared == nil || ctx.shared.registry == nil {
		return nil
	}
	component, ok := ctx.shared.registry.Get(name)
	if !ok || component.Type != ComponentTypeFunction {
		return nil
	}
	attempts, ok := int32Config(component.Config, "max_attempts")
	if !ok || attempts < 2 {
		return nil
	}
	policy := &StepConfig{MaxAttempts: int(attempts), MaxInterval: time.Minute, Backoff: "exponential", Multiplier: 2}
	if value, ok := int32Config(component.Config, "initial_interval_ms"); ok && value > 0 {
		policy.InitialInterval = time.Duration(value) * time.Millisecond
	}
	if value, ok := int32Config(component.Config, "max_interval_ms"); ok && value > 0 {
		policy.MaxInterval = time.Duration(value) * time.Millisecond
	}
	if policy.MaxInterval < policy.InitialInterval {
		policy.MaxInterval = policy.InitialInterval
	}
	switch component.Config["backoff_type"] {
	case "constant", "linear", "exponential":
		policy.Backoff = component.Config["backoff_type"]
	}
	if value, ok := float64Config(component.Config, "backoff_multiplier"); ok && value > 0 {
		policy.Multiplier = value
	}
	return policy
}

// runStepWithRetries runs one step until it succeeds or its attempts are
// spent. With durable activations every attempt is admitted and recorded by
// the runtime under the same step identity; without them the attempts are
// counted here.
func runStepWithRetries[T any](ctx *Context, name, stepKey string, plan activationPlan, activationEnabled bool, fn func(context.Context, string) (T, error), policy *StepConfig) (T, error) {
	var zero T
	if activationEnabled {
		// Keep the step in flight across the backoff, so a sibling durable wait
		// does not release the run's lease between two attempts.
		reservation := newCorrelationID("step-inflight")
		ctx.shared.activity.beginStarted()
		ctx.shared.activity.beginFinished(reservation, true)
		defer ctx.shared.activity.settled(reservation)
		ctx = ctx.withParentCorrelationID(ctx.parentCID)
		ctx.enclosingActivations = append(slices.Clip(ctx.enclosingActivations), reservation)
	}
	for attempt := uint32(1); ; attempt++ {
		var result T
		var err error
		if activationEnabled {
			result, err = runActivatedStep(ctx, name, stepKey, plan, fn, policy)
			var retry *stepRetryReady
			if !errors.As(err, &retry) {
				return result, err
			}
			attempt = retry.attempt
		} else {
			// Give the handler its own zero-based attempt number, as the
			// activated path does, so ctx.Attempt() advances across retries.
			scope := ctx.withParentCorrelationID(ctx.parentCID)
			stepAttempt := int(attempt) - 1
			scope.stepAttempt = &stepAttempt
			// Only the handler's own error is retried. A checkpoint that fails
			// after the handler succeeded must reach the workflow: the output
			// is already cached locally, so another pass would return it as a
			// success that was never persisted.
			handlerFailed := false
			result, err = runLegacyStep(scope, name, stepKey, func(stepContext context.Context, correlationID string) (T, error) {
				out, handlerErr := fn(stepContext, correlationID)
				handlerFailed = handlerErr != nil
				return out, handlerErr
			})
			var activationErr *ActivationError
			var suspension *durableSleepSuspensionError
			if err == nil || !handlerFailed || int(attempt) >= policy.MaxAttempts || ctx.Err() != nil ||
				errors.As(err, &activationErr) || errors.As(err, &suspension) || IsWaitingForUserInput(err) ||
				permanentError(err) {
				return result, err
			}
		}
		timer := time.NewTimer(policy.delay(attempt))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return zero, ctx.Err()
		}
	}
}

func runLegacyStep[T any](ctx *Context, name, stepKey string, fn func(context.Context, string) (T, error)) (T, error) {
	var zero T
	stepType := string(ctx.ComponentType())
	if stepType == "" {
		stepType = "function"
	}
	if payload, ok := ctx.completedStepPayload(stepKey); ok && ctx.isHITLReplay() {
		var cached T
		if err := json.Unmarshal(payload, &cached); err != nil {
			return zero, fmt.Errorf("agnt5: decode replayed step %q: %w", name, err)
		}
		return cached, nil
	}
	stepCorrelationID := newCorrelationID("step")
	parentCorrelationID := ctx.parentCorrelationID()
	startedTimestampNS := time.Now().UnixNano()
	_ = ctx.Emit(Event{
		Type:                "workflow.step.started",
		CorrelationID:       stepCorrelationID,
		ParentCorrelationID: parentCorrelationID,
		SourceTimestampNS:   startedTimestampNS,
		Data: map[string]any{
			"name":                  name,
			"step_key":              stepKey,
			"component_type":        "step",
			"correlation_id":        stepCorrelationID,
			"parent_correlation_id": parentCorrelationID,
			"timestamp_ns":          startedTimestampNS,
		},
	})

	if payload, ok := ctx.completedStepPayload(stepKey); ok {
		var cached T
		if err := json.Unmarshal(payload, &cached); err != nil {
			return zero, fmt.Errorf("agnt5: decode replayed step %q: %w", name, err)
		}
		_ = ctx.Emit(Event{
			Type:                "workflow.step.completed",
			CorrelationID:       stepCorrelationID,
			ParentCorrelationID: parentCorrelationID,
			SourceTimestampNS:   time.Now().UnixNano(),
			Data: map[string]any{
				"name":                  name,
				"step_key":              stepKey,
				"cache_hit":             true,
				"component_type":        "step",
				"correlation_id":        stepCorrelationID,
				"parent_correlation_id": parentCorrelationID,
			},
		})
		return cached, nil
	}

	if ctx.checkpointWriter != nil && ctx.projectID != "" {
		started, err := ctx.checkpointWriter.Checkpoint(ctx, &pb.CheckpointRequest{
			ProjectId: ctx.projectID,
			Checkpoint: &pb.DurableStepCheckpoint{
				RunId:    ctx.RunID(),
				StepKey:  stepKey,
				StepName: name,
				StepType: stepType,
				Type:     pb.CheckpointType_CHECKPOINT_TYPE_STEP_STARTED,
			},
		})
		if err != nil {
			return zero, err
		}
		if started.GetMemoized() {
			var cached T
			if err := json.Unmarshal(started.GetCachedOutput(), &cached); err != nil {
				return zero, fmt.Errorf("agnt5: decode memoized step %q: %w", name, err)
			}
			_ = ctx.Emit(Event{
				Type:                "workflow.step.completed",
				CorrelationID:       stepCorrelationID,
				ParentCorrelationID: parentCorrelationID,
				SourceTimestampNS:   time.Now().UnixNano(),
				Data: map[string]any{
					"name":                  name,
					"step_key":              stepKey,
					"cache_hit":             true,
					"component_type":        "step",
					"correlation_id":        stepCorrelationID,
					"parent_correlation_id": parentCorrelationID,
				},
			})
			ctx.recordCompletedStep(stepKey, started.GetCachedOutput(), false)
			return cached, nil
		}
	}

	startedAt := time.Now()
	out, err := fn(ctx.withKeyedStep(stepKey), stepCorrelationID)
	if err != nil {
		if ctx.checkpointWriter != nil && ctx.projectID != "" {
			_, _ = ctx.checkpointWriter.Checkpoint(ctx, &pb.CheckpointRequest{
				ProjectId: ctx.projectID,
				Checkpoint: &pb.DurableStepCheckpoint{
					RunId:        ctx.RunID(),
					StepKey:      stepKey,
					StepName:     name,
					StepType:     stepType,
					Type:         pb.CheckpointType_CHECKPOINT_TYPE_STEP_FAILED,
					ErrorMessage: err.Error(),
					ErrorType:    fmt.Sprintf("%T", err),
					LatencyMs:    time.Since(startedAt).Milliseconds(),
				},
			})
		}
		_ = ctx.Emit(Event{
			Type:                "workflow.step.failed",
			CorrelationID:       stepCorrelationID,
			ParentCorrelationID: parentCorrelationID,
			SourceTimestampNS:   time.Now().UnixNano(),
			Data: map[string]any{
				"name":                  name,
				"step_key":              stepKey,
				"error":                 err.Error(),
				"component_type":        "step",
				"correlation_id":        stepCorrelationID,
				"parent_correlation_id": parentCorrelationID,
			},
		})
		return zero, err
	}

	payload, marshalErr := json.Marshal(out)
	if marshalErr != nil {
		return zero, fmt.Errorf("agnt5: encode step %q output: %w", name, marshalErr)
	}
	ctx.recordCompletedStep(stepKey, payload, false)
	if ctx.checkpointWriter != nil && ctx.projectID != "" {
		if _, err := ctx.checkpointWriter.Checkpoint(ctx, &pb.CheckpointRequest{
			ProjectId: ctx.projectID,
			Checkpoint: &pb.DurableStepCheckpoint{
				RunId:     ctx.RunID(),
				StepKey:   stepKey,
				StepName:  name,
				StepType:  stepType,
				Type:      pb.CheckpointType_CHECKPOINT_TYPE_STEP_COMPLETED,
				Payload:   payload,
				LatencyMs: time.Since(startedAt).Milliseconds(),
			},
		}); err != nil {
			return zero, err
		}
	}
	_ = ctx.Emit(Event{
		Type:                "workflow.step.completed",
		CorrelationID:       stepCorrelationID,
		ParentCorrelationID: parentCorrelationID,
		SourceTimestampNS:   time.Now().UnixNano(),
		Data: map[string]any{
			"name":                  name,
			"step_key":              stepKey,
			"cache_hit":             false,
			"component_type":        "step",
			"correlation_id":        stepCorrelationID,
			"parent_correlation_id": parentCorrelationID,
		},
	})
	return out, nil
}

func runActivatedStep[T any](ctx *Context, name, stepKey string, plan activationPlan, fn func(context.Context, string) (T, error), policies ...*StepConfig) (T, error) {
	var policy *StepConfig
	if len(policies) > 0 {
		policy = policies[0]
	}
	if policy != nil {
		if err := ctx.Err(); err != nil {
			var zero T
			return zero, err
		}
	}
	var zero T
	workerSessionID := ctx.Metadata("worker_session_id")
	if workerSessionID == "" {
		workerSessionID = ctx.Metadata("worker_id")
	}
	runAuthority := ctx.Metadata("run_authority")
	if runAuthority == "" {
		runAuthority = ctx.InvocationID()
	}
	leaseAuthority := ctx.Metadata("lease_authority")
	if leaseAuthority == "" {
		leaseAuthority = ctx.LeaseID()
	}
	if ctx.projectID == "" || ctx.RunID() == "" || workerSessionID == "" || runAuthority == "" || leaseAuthority == "" {
		return zero, newActivationError(
			ActivationErrorDurabilityUnavailable,
			"durable activation requires project, run, worker-session, run, and lease authority",
			"",
			0,
			nil,
		)
	}

	parentActivationID := parentActivationID(ctx)
	if parentActivationID == "" && ctx.invocation.mayHaveCheckpoints {
		saved, found, ambiguous, err := checkpointedStep[T](ctx, name, stepKey, plan.numbered)
		if err != nil || found {
			return saved, err
		}
		if ambiguous {
			// Taking the result could skip this step and running it could do
			// it twice. Only what was recorded since the upgrade is certain.
			fn = func(context.Context, string) (T, error) {
				return zero, newActivationError(ActivationErrorNondeterministicReplay, fmt.Sprintf(
					"this run began on an SDK version that numbered steps across the whole run, so the saved result %q "+
						"may be that of a step %q inside another step. Start the run again, or finish it on that version. "+
						"StepWithKey names a step without counting", stepKey, name), "", 0, nil)
			}
		}
	}
	expectedActivationID := activationID(ctx.projectID, ctx.RunID(), parentActivationID, pb.ActivationKind_ACTIVATION_KIND_STEP, plan.stableKey)
	beginRequest := &pb.BeginActivationRequest{
		ProjectId:                  ctx.projectID,
		RunId:                      ctx.RunID(),
		ParentActivationId:         parentActivationID,
		Kind:                       pb.ActivationKind_ACTIVATION_KIND_STEP,
		StableKey:                  plan.stableKey,
		InputDigest:                cloneBytes(plan.inputDigest),
		DefinitionDigest:           cloneBytes(plan.definitionDigest),
		RecoveryPolicy:             pb.ActivationRecoveryPolicy_ACTIVATION_RECOVERY_POLICY_DURABLE_STEPS,
		WorkerSessionId:            workerSessionID,
		RunAuthority:               []byte(runAuthority),
		LeaseAuthority:             []byte(leaseAuthority),
		DisplayName:                name,
		DisplayParentCorrelationId: ctx.displayParentCorrelationID(),
		InputData: activationInputData(map[string]any{
			"step_name": name,
			"step_key":  stepKey,
			"input":     plan.input,
		}),
	}
	if recorder := ctx.stepWriteRecorder(); recorder != nil {
		// A begin refuses a cancelled invocation before the body runs; the
		// write path has no begin, so it checks here.
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		attempt, claimed, running := ctx.shared.claimWriteAttempt(expectedActivationID)
		if claimed {
			return runWrittenStep(ctx, name, stepKey, policy, fn, beginRequest, expectedActivationID, recorder, attempt)
		}
		if running {
			// A begin for a step active under this session, lease and attempt
			// answers EXECUTE with the same fence, which would run the body a
			// second time alongside the first. Refuse it as contended instead.
			return zero, newActivationError(ActivationErrorContended, fmt.Sprintf("activation is already executing in attempt %d", attempt), expectedActivationID, attempt, nil)
		}
		// This invocation already ran the step: the classic begin replays
		// what was recorded.
	}
	return beginAndRunStep(ctx, name, stepKey, policy, fn, beginRequest, expectedActivationID, nil)
}

// checkpointCreated is the record type of a step saved as a checkpoint.
const checkpointCreated = "checkpoint.created"

// checkpointedStep returns the result an earlier attempt saved as a checkpoint,
// before the worker could use durable steps. Starting an activation doesn't
// look there, so without this an upgraded worker would run the step again.
//
// Only steps outside any other step are looked up. Checkpoints numbered steps
// across the whole run, so inside a step the same key can be another step's.
// For the same reason a numbered key outside one can be that of a step made
// inside a step that this attempt didn't run. Such a result is ambiguous
// unless it was saved after every step replayed so far.
func checkpointedStep[T any](ctx *Context, name, stepKey string, numbered bool) (saved T, found, ambiguous bool, err error) {
	var zero T
	response, err := findByStepKey(ctx, stepKey)
	if err != nil {
		return zero, false, false, err
	}
	if !response.GetFound() {
		return zero, false, false, nil
	}
	record := response.GetRecord()
	inOrder := ctx.shared.replayedStep(record)
	if kind := record.GetEventType(); kind != "" && kind != checkpointCreated {
		// Saved as an activation since the upgrade. Its begin replays it.
		return zero, false, false, nil
	}
	if numbered && (!inOrder || ctx.shared.ranNested(stepKey[:strings.LastIndex(stepKey, ":")])) {
		return zero, false, true, nil
	}
	if err := json.Unmarshal(record.GetData(), &saved); err != nil {
		return zero, false, false, fmt.Errorf("agnt5: decode saved step %q: %w", name, err)
	}
	ctx.recordCompletedStep(stepKey, record.GetData(), true)
	return saved, true, false, nil
}

// findByStepKey reads the result the run holds under a key, whichever step it
// is of.
func findByStepKey(ctx *Context, stepKey string) (*pb.FindByStepKeyResponse, error) {
	request := &pb.FindByStepKeyRequest{ProjectId: ctx.projectID, RunId: ctx.RunID(), StepKey: stepKey}
	for attempt := 0; ; attempt++ {
		response, err := ctx.checkpointWriter.FindByStepKey(ctx, request)
		if err == nil {
			return response, nil
		}
		if isRetryableActivationRPCError(err) && attempt+1 < activationRPCAttempts && waitActivationRPCRetry(ctx, attempt) {
			continue
		}
		return nil, activationRPCError(ctx, "FindByStepKey", err)
	}
}

// replayedStep notes a step outside any other step whose body this attempt
// skips, and reports whether it was saved after all the ones noted before.
// The runtime may no longer know when a step was saved, which is not in order.
func (s *contextShared) replayedStep(record *pb.Record) (inOrder bool) {
	s.stepMu.Lock()
	defer s.stepMu.Unlock()
	known := record.GetEventType() != ""
	inOrder = !s.replayed || (known && !s.replayedUnknown && record.GetOffset() > s.replayedThrough)
	s.replayed = true
	s.replayedUnknown = s.replayedUnknown || !known
	s.replayedThrough = max(s.replayedThrough, record.GetOffset())
	return inOrder
}

// ranNested reports whether this attempt numbered a step of this name inside
// another step.
func (s *contextShared) ranNested(namespace string) bool {
	s.stepMu.Lock()
	defer s.stepMu.Unlock()
	for counter := range s.stepCounts {
		if counter.parentID != "" && counter.namespace == namespace {
			return true
		}
	}
	return false
}

// stepBodyResult is what one run of a step's body produced, as attempt.
type stepBodyResult[T any] struct {
	out       T
	err       error
	startedAt time.Time
	attempt   uint32
}

// beginAndRunStep records a step with the classic calls: BeginActivation,
// then the body, then CompleteActivation or FailActivation. A body that
// already ran, before a step write turned out not to apply, is passed in ran.
func beginAndRunStep[T any](ctx *Context, name, stepKey string, policy *StepConfig, fn func(context.Context, string) (T, error), beginRequest *pb.BeginActivationRequest, expectedActivationID string, ran *stepBodyResult[T]) (T, error) {
	var zero T
	begin, err := ctx.activationWriter.BeginActivation(ctx, beginRequest)
	if err != nil {
		return zero, err
	}
	// Every way out ends this activation's count, including an output that can't be encoded.
	defer ctx.shared.activity.settledIfAdmitted(begin)
	if policy != nil {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
	}
	if cached, done, err := admitStepDecision[T](ctx, name, stepKey, begin, expectedActivationID); done {
		return cached, err
	}
	return settleStep(ctx, name, stepKey, policy, begin, runOrReuseStepBody(ctx, policy, fn, begin, ran))
}

// runOrReuseStepBody returns the body's result for the attempt a begin
// admitted. A body that already ran as that attempt is not run again. One
// that ran as another attempt runs again as the admitted one, as any retry
// would: an earlier send of its write may have been recorded, so the runtime
// has moved past the attempt it ran as, and that result can't be recorded
// under this one.
func runOrReuseStepBody[T any](ctx *Context, policy *StepConfig, fn func(context.Context, string) (T, error), begin *pb.BeginActivationResponse, ran *stepBodyResult[T]) stepBodyResult[T] {
	if ran != nil && ran.attempt == begin.GetAttempt() {
		return *ran
	}
	return runStepBody(ctx, policy, fn, begin.GetActivationId(), begin.GetAttempt())
}

// admitStepDecision handles a begin decision. done is false only for EXECUTE,
// when the step runs under the returned fence.
func admitStepDecision[T any](ctx *Context, name, stepKey string, begin *pb.BeginActivationResponse, expectedActivationID string) (T, bool, error) {
	var zero T
	if begin.GetActivationId() != expectedActivationID {
		return zero, true, newActivationError(
			ActivationErrorUnknownOutcome,
			fmt.Sprintf("runtime returned activation ID %q, want %q", begin.GetActivationId(), expectedActivationID),
			begin.GetActivationId(),
			begin.GetAttempt(),
			nil,
		)
	}

	if begin.GetOutcome() != pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE {
		ctx.skippedStep(begin.GetAttempt())
	}
	switch begin.GetOutcome() {
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY:
		payload, payloadErr := inlineActivationBytes(begin.GetReplayResult())
		if payloadErr != nil {
			return zero, true, payloadErr
		}
		var cached T
		if err := json.Unmarshal(payload, &cached); err != nil {
			return zero, true, fmt.Errorf("agnt5: decode replayed activation step %q: %w", name, err)
		}
		// A replayed begin appends nothing to the journal; the accepted
		// record already carries the step boundary.
		ctx.recordCompletedStep(stepKey, payload, true)
		return cached, true, nil
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_WAIT:
		message := "activation is already executing"
		if wait := begin.GetWait(); wait != nil {
			message = fmt.Sprintf("activation is already executing in attempt %d", wait.GetAttempt())
		}
		return zero, true, newActivationError(ActivationErrorContended, message, begin.GetActivationId(), begin.GetAttempt(), nil)
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CONFLICT:
		message := "stable step key was reused with different input or definition"
		if conflict := begin.GetConflict(); conflict != nil && conflict.GetMessage() != "" {
			message = conflict.GetMessage()
		}
		return zero, true, newActivationError(ActivationErrorNondeterministicReplay, message, begin.GetActivationId(), begin.GetAttempt(), nil)
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CANCELLED:
		return zero, true, newActivationError(ActivationErrorCancelled, "activation was cancelled", begin.GetActivationId(), begin.GetAttempt(), nil)
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_UNKNOWN_OUTCOME:
		message := "activation has an unknown external outcome"
		if unknown := begin.GetUnknownOutcome(); unknown != nil && unknown.GetErrorCode() != "" {
			message += ": " + unknown.GetErrorCode()
		}
		// The step's own error, when it is what the record holds, so code that
		// reads it takes the branch it took when the step first failed.
		recorded := recordedStepFailure(ctx, name, begin)
		if recorded != nil {
			message += ": " + recorded.Error()
		}
		return zero, true, newActivationError(ActivationErrorUnknownOutcome, message, begin.GetActivationId(), begin.GetAttempt(), recorded)
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE:
		if begin.GetAttempt() == 0 || len(begin.GetFenceToken()) == 0 {
			return zero, true, newActivationError(ActivationErrorUnknownOutcome, "EXECUTE receipt is missing fenced authority", begin.GetActivationId(), begin.GetAttempt(), nil)
		}
		return zero, false, nil
	default:
		return zero, true, newActivationError(ActivationErrorUnknownOutcome, "runtime returned an unspecified activation decision", begin.GetActivationId(), begin.GetAttempt(), nil)
	}
}

// runStepBody runs the step's body once, as the given attempt.
func runStepBody[T any](ctx *Context, policy *StepConfig, fn func(context.Context, string) (T, error), activationID string, attempt uint32) stepBodyResult[T] {
	// The activation record is the step boundary: its ID is the correlation
	// ID nested events parent to, and the runtime journals started/completed/
	// failed from the activation RPCs themselves.
	execution := ActivationExecution{
		ActivationID:   activationID,
		Attempt:        attempt,
		IdempotencyKey: "agnt5:" + activationID,
	}
	startedAt := time.Now()
	out, userErr := func() (result T, err error) {
		timer := startCoreTimer(ctx, "business")
		defer func() { timer.finish(ctx, err) }()
		scope := ctx.withActivationExecution(execution)
		if policy != nil {
			attempt := int(attempt) - 1
			scope.stepAttempt = &attempt
		}
		result, err = fn(scope, activationID)
		if err == nil {
			timer.outcome = "success"
		}
		return result, err
	}()
	return stepBodyResult[T]{out: out, err: userErr, startedAt: startedAt, attempt: attempt}
}

// bodyErrorEndsStep reports a body error that ends the step without
// recording it. A durable sleep or a pause for user input isn't an outcome of
// the step: the run stops here, and runs the step again when it resumes. With
// a retry policy, neither is a nested activation error.
func bodyErrorEndsStep(policy *StepConfig, err error) bool {
	var suspension *durableSleepSuspensionError
	if errors.As(err, &suspension) || IsWaitingForUserInput(err) {
		return true
	}
	var activationErr *ActivationError
	return policy != nil && errors.As(err, &activationErr)
}

// stepRetryable reports whether a failed attempt should be retried. An error
// that says it fails the same way every time is not retried, so a refused
// file doesn't spend the step's attempts.
func stepRetryable(policy *StepConfig, attempt uint32, err error) bool {
	return policy != nil && int(attempt) < policy.MaxAttempts && !permanentError(err)
}

const stepFailedCode = "STEP_FAILED"

// stepErrorKinds lists what this package's own errors match in their Is
// methods, and which of them are instructions to the SDK.
var stepErrorKinds = steperror.Kinds{
	Known: []error{
		ErrDurabilityUnavailable, ErrNondeterministicReplay, ErrStaleActivationAuthority, ErrActivationCancelled,
		ErrActivationContended, ErrActivationUnknownOutcome, ErrToolCannotPause, ErrConnectLink, ErrConnectedAccountNotFound,
	},
	Package: reflect.TypeFor[ActivationError]().PkgPath(),
	Instruction: func(err error) bool {
		switch err.(type) {
		case *durableSleepSuspensionError, *WaitingForUserInputError, *stepRetryReady, *unrecordedToolCallError:
			return true
		}
		return false
	},
}

// recordedStepFailure returns the step's own error from an earlier attempt, or
// nil. It matches in errors.Is and errors.As what the step's error matched, so a
// retry loop goes the same way when the run is replayed.
func recordedStepFailure(ctx *Context, name string, begin *pb.BeginActivationResponse) error {
	recorded := struct {
		Message *string `json:"message"`
		steperror.Failure
	}{}
	if !readRecordedFailure(begin, stepFailedCode, &recorded) || recorded.Message == nil {
		return nil
	}
	recorded.Failure.Message = *recorded.Message
	return recorded.Failure.Restored(func() {
		ctx.Logger().Warn(steperror.Warning, "step", name)
	})
}

func stepFailureRequest(err error, retryable bool, startedAt time.Time) *pb.FailActivationRequest {
	failure := steperror.Save(err, stepErrorKinds)
	// Runs, traces and other SDKs read these two.
	failure.Message = err.Error()
	errorData, _ := json.Marshal(struct {
		Type string `json:"type"`
		*steperror.Failure
	}{fmt.Sprintf("%T", err), failure})
	return &pb.FailActivationRequest{
		ErrorCode:                stepFailedCode,
		ErrorData:                inlineActivationPayload(errorData),
		Retryable:                retryable,
		ExternalOutcomeCertainty: pb.ActivationExternalOutcomeCertainty_ACTIVATION_EXTERNAL_OUTCOME_CERTAINTY_UNKNOWN,
		LatencyMs:                time.Since(startedAt).Milliseconds(),
	}
}

func stepCompletionRequest(payload []byte, startedAt time.Time) *pb.CompleteActivationRequest {
	outputDigest := sha256.Sum256(payload)
	return &pb.CompleteActivationRequest{
		Output:       inlineActivationPayload(payload),
		OutputDigest: outputDigest[:],
		Usage:        &pb.ActivationUsage{LatencyMs: time.Since(startedAt).Milliseconds()},
	}
}

// settleStep records the body's outcome under an admitted begin.
func settleStep[T any](ctx *Context, name, stepKey string, policy *StepConfig, begin *pb.BeginActivationResponse, result stepBodyResult[T]) (T, error) {
	var zero T
	if policy != nil {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
	}
	if userErr := result.err; userErr != nil {
		if bodyErrorEndsStep(policy, userErr) {
			return zero, userErr
		}
		retryable := stepRetryable(policy, begin.GetAttempt(), userErr)
		request := stepFailureRequest(userErr, retryable, result.startedAt)
		request.ProjectId = ctx.projectID
		request.RunId = ctx.RunID()
		request.ActivationId = begin.GetActivationId()
		request.Attempt = begin.GetAttempt()
		request.FenceToken = cloneBytes(begin.GetFenceToken())
		failed, failErr := ctx.activationWriter.FailActivation(ctx, request)
		if failErr != nil {
			return zero, fmt.Errorf("agnt5: record failure for step %q: %w (user error: %v)", name, failErr, userErr)
		}
		if !failed.GetAccepted() || (policy != nil && (failed.GetActivationId() != begin.GetActivationId() || failed.GetAttempt() != begin.GetAttempt())) {
			return zero, newActivationError(ActivationErrorUnknownOutcome, "runtime did not accept the step failure", begin.GetActivationId(), begin.GetAttempt(), userErr)
		}
		if retryable && failed.GetStatus() == pb.ActivationStatus_ACTIVATION_STATUS_RETRY_READY {
			return zero, &stepRetryReady{cause: userErr, attempt: begin.GetAttempt()}
		}
		return zero, userErr
	}

	payload, marshalErr := json.Marshal(result.out)
	if marshalErr != nil {
		return zero, fmt.Errorf("agnt5: encode step %q output: %w", name, marshalErr)
	}
	request := stepCompletionRequest(payload, result.startedAt)
	request.ProjectId = ctx.projectID
	request.RunId = ctx.RunID()
	request.ActivationId = begin.GetActivationId()
	request.Attempt = begin.GetAttempt()
	request.FenceToken = cloneBytes(begin.GetFenceToken())
	completed, err := ctx.activationWriter.CompleteActivation(ctx, request)
	if err != nil {
		return zero, err
	}
	if policy != nil {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
	}
	if !completed.GetAccepted() || completed.GetActivationId() != begin.GetActivationId() || completed.GetAttempt() != begin.GetAttempt() {
		return zero, newActivationError(ActivationErrorUnknownOutcome, "runtime returned an invalid completion receipt", begin.GetActivationId(), begin.GetAttempt(), nil)
	}
	ctx.recordCompletedStep(stepKey, payload, true)
	return result.out, nil
}

// runWrittenStep records a step with one write after its body runs. The run
// was assigned with nothing recorded and this worker is its only writer, so a
// step it has not written has no recorded state and needs no begin. The
// runtime still decides the write against the journal: whenever the step does
// have a recorded state, it writes nothing and answers what a begin would
// have, and the step continues on the classic calls.
func runWrittenStep[T any](ctx *Context, name, stepKey string, policy *StepConfig, fn func(context.Context, string) (T, error), beginRequest *pb.BeginActivationRequest, activationID string, recorder stepWriteRecorder, attempt uint32) (T, error) {
	var zero T
	defer ctx.shared.finishWriteAttempt(activationID)
	// The step counts as running, as an admitted begin would make it, so a
	// durable wait elsewhere in the run keeps the lease until it settles.
	ctx.shared.activity.beginStarted()
	ctx.shared.activity.beginFinished(activationID, true)
	defer ctx.shared.activity.settled(activationID)

	step := startWrittenStep(ctx, recorder, beginRequest, activationID, attempt)
	ctx.shared.trackUnstartedStep(step)
	endBody := func() {
		ctx.shared.untrackUnstartedStep(step)
		step.finish()
	}
	// A body that panics must not leave its late begin to record the step as
	// started after the invocation is gone.
	defer endBody()
	result := runStepBody(ctx, policy, fn, activationID, attempt)
	result.startedAt = step.startedAt
	endBody()
	if admitted := step.admittedBegin(); admitted != nil {
		// A child needed the step active and the late begin recorded
		// nothing, so the step was begun with the classic call: it settles
		// under that begin's fence.
		return settleStep(ctx, name, stepKey, policy, admitted, runOrReuseStepBody(ctx, policy, fn, admitted, &result))
	}
	if policy != nil {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
	}

	write := &pb.ActivationWrite{
		Begin:       beginRequest,
		Attempt:     attempt,
		StartedAtMs: step.startedAt.UnixMilli(),
	}
	var payload []byte
	retryable := false
	if result.err != nil {
		if bodyErrorEndsStep(policy, result.err) {
			return zero, result.err
		}
		retryable = stepRetryable(policy, attempt, result.err)
		write.Outcome = &pb.ActivationWrite_Failed{Failed: stepFailureRequest(result.err, retryable, step.startedAt)}
	} else {
		var marshalErr error
		payload, marshalErr = json.Marshal(result.out)
		if marshalErr != nil {
			return zero, fmt.Errorf("agnt5: encode step %q output: %w", name, marshalErr)
		}
		write.Outcome = &pb.ActivationWrite_Completed{Completed: stepCompletionRequest(payload, step.startedAt)}
	}

	written, err := recorder.WriteActivation(ctx, step.target, write)
	if errors.Is(err, errActivationWritesUnsupported) {
		ctx.shared.stopActivationWrites()
		var unsupported *stepWritesUnsupportedError
		mayHaveLanded := errors.As(err, &unsupported) && unsupported.mayHaveLanded
		if started := step.started; started != nil && !mayHaveLanded {
			// The late begin recorded the step as active under this attempt,
			// and a begin would answer EXECUTE with that same fence. Settle
			// under it directly. Not when an earlier send of the outcome may
			// have landed: it settled the step with its own latency, and a
			// completion sent now carries another, which the runtime refuses
			// as a conflict where a begin replays it.
			return settleStep(ctx, name, stepKey, policy, &pb.BeginActivationResponse{
				Outcome:      pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE,
				ActivationId: activationID,
				Attempt:      attempt,
				FenceToken:   cloneBytes(started.GetFenceToken()),
			}, result)
		}
		// An earlier send may have been recorded; the begin says what the
		// step holds, and the body runs again if its attempt was used up.
		return beginAndRunStep(ctx, name, stepKey, policy, fn, beginRequest, activationID, &result)
	}
	if err != nil {
		if result.err != nil {
			return zero, fmt.Errorf("agnt5: record failure for step %q: %w (user error: %v)", name, err, result.err)
		}
		return zero, err
	}
	switch written.GetOutcome() {
	case pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_WRITTEN,
		pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_REPLAYED:
		if (written.GetActivationId() != "" && written.GetActivationId() != activationID) || written.GetAttempt() != attempt {
			return zero, newActivationError(ActivationErrorUnknownOutcome, "runtime returned an invalid step write receipt", written.GetActivationId(), written.GetAttempt(), result.err)
		}
		if result.err != nil {
			if retryable && written.GetStatus() == pb.ActivationStatus_ACTIVATION_STATUS_RETRY_READY {
				ctx.shared.recordWriteRetry(activationID, attempt)
				return zero, &stepRetryReady{cause: result.err, attempt: attempt}
			}
			return zero, result.err
		}
		ctx.recordCompletedStep(stepKey, payload, true)
		return result.out, nil
	case pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_DECIDED:
		// The step has a recorded state this worker didn't know about, so it
		// no longer knows what the run has recorded.
		decision := written.GetDecision()
		step.decided(decision)
		if decision.GetOutcome() == pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE {
			return beginAndRunStep(ctx, name, stepKey, policy, fn, beginRequest, activationID, &result)
		}
		cached, _, err := admitStepDecision[T](ctx, name, stepKey, decision, activationID)
		return cached, err
	case pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_REFUSED:
		return zero, activationWriteRefusal(written)
	default:
		return zero, newActivationError(ActivationErrorUnknownOutcome, "runtime returned an unspecified step write outcome", activationID, attempt, result.err)
	}
}
