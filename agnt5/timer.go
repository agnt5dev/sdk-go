package agnt5

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// SleepOption configures one workflow sleep.
type SleepOption func(*sleepOptions)

type sleepOptions struct {
	key string
}

// WithSleepKey assigns a stable key to a durable sleep. Use explicit keys in
// branches, loops, and fan-out where source-order ordinals are not stable.
//
// A key names one pause in the run, as StepWithKey's key names one step. Where
// the runtime keeps the pause, a second sleep with the same key returns at once.
// In a loop, give each pause its own key, such as fmt.Sprintf("poll-%d", i).
func WithSleepKey(key string) SleepOption {
	return func(options *sleepOptions) {
		options.key = strings.TrimSpace(key)
	}
}

type durableSleepSuspensionError struct {
	suspension *pb.WorkerSuspension
}

func (e *durableSleepSuspensionError) Error() string {
	if e == nil || e.suspension == nil {
		return "agnt5: durable sleep suspended"
	}
	return "agnt5: durable sleep suspended: " + e.suspension.GetTimerKey()
}

// Sleep waits locally outside a negotiated runtime context and yields a typed
// durable suspension when durable_suspension_v1 is available.
//
// The suspension is an error that ends this attempt of the run: return it, on
// its own or wrapped with %w. Code that handles every error of a step, such as
// a cleanup, also runs for a pause inside it.
//
// Inside a step, the step's function starts again from the top when the run
// resumes. Put work that comes before the pause in a step of its own, which
// isn't run twice.
func (c *Context) Sleep(duration time.Duration, opts ...SleepOption) error {
	if c == nil {
		return context.Canceled
	}
	if duration < 0 {
		return fmt.Errorf("agnt5: sleep duration cannot be negative")
	}
	if duration == 0 {
		return nil
	}
	if err := c.durableStepsRefused(); err != nil {
		return err
	}
	options := sleepOptions{}
	for _, option := range opts {
		if option != nil {
			option(&options)
		}
	}

	if c.Metadata(durableSuspensionV1Capability) != "true" {
		timer := time.NewTimer(duration)
		defer timer.Stop()
		select {
		case <-timer.C:
			return nil
		case <-c.Done():
			return c.Err()
		}
	}
	if c.activationWriter == nil {
		return newActivationError(
			ActivationErrorDurabilityUnavailable,
			"runtime negotiated durable_suspension_v1 but no activation writer is configured",
			"",
			0,
			nil,
		)
	}
	if options.key == "" {
		return c.sleepUnnamed(duration)
	}
	return c.sleepKeyed(sleepKeyPrefix+options.key, duration)
}

// sleepKeyed waits for a pause that its key alone names in the run.
func (c *Context) sleepKeyed(timerKey string, duration time.Duration) error {
	if _, completed := c.completedStepPayload(timerKey); completed {
		return nil
	}
	timerID := c.sleepID(timerKey)
	if fired := c.firedTimer(timerKey); fired != "" {
		if fired != timerID {
			return unexpectedTimerError(fired)
		}
		c.recordFinishedSleep(timerKey, timerID, false)
		return nil
	}
	begin, request, err := c.beginSleep(timerKey, duration)
	if err != nil {
		return err
	}
	return c.waitForSleep(begin, request, duration)
}

// durableSleepDelayMS is the delay a timer is recorded with.
func durableSleepDelayMS(duration time.Duration) int64 {
	return max(duration.Milliseconds(), 1)
}

// firedTimer returns the activation of the timer that resumed this run, if its
// key is timerKey.
func (c *Context) firedTimer(timerKey string) string {
	if c.Metadata("timer_key") != timerKey {
		return ""
	}
	return c.Metadata("activation_id")
}

func unexpectedTimerError(activationID string) error {
	return newActivationError(
		ActivationErrorNondeterministicReplay,
		"timer resume authority does not match the deterministic sleep activation",
		activationID,
		0,
		nil,
	)
}

// recordFinishedSleep remembers a finished pause under its key, with the
// activation it was, so that another pause of that key isn't taken for it.
//
// The runtime leaves a timer's activation suspended once it fires, so a later
// begin would wait on it. Later pauses keep carrying those.
func (c *Context) recordFinishedSleep(timerKey, timerID string, runtimeRecorded bool) {
	c.recordCompletedStep(timerKey, []byte(strconv.Quote(timerID)), runtimeRecorded)
}

// beginSleep starts a pause's timer activation, or reads the state it has.
func (c *Context) beginSleep(timerKey string, duration time.Duration) (*pb.BeginActivationResponse, *pb.BeginActivationRequest, error) {
	delayMS := durableSleepDelayMS(duration)
	canonicalInput, err := canonicalActivationValue(map[string]any{
		"delay_ms":  delayMS,
		"timer_key": timerKey,
	})
	if err != nil {
		return nil, nil, newActivationError(ActivationErrorInvalidArgument, err.Error(), "", 0, err)
	}
	inputDigest := sha256.Sum256(canonicalInput)
	definitionDigest, err := activationDefinitionDigestFromContext(c)
	if err != nil {
		return nil, nil, err
	}
	workerSessionID := c.Metadata("worker_session_id")
	if workerSessionID == "" {
		workerSessionID = c.Metadata("worker_id")
	}
	runAuthority := c.Metadata("run_authority")
	if runAuthority == "" {
		runAuthority = c.InvocationID()
	}
	leaseAuthority := c.Metadata("lease_authority")
	if leaseAuthority == "" {
		leaseAuthority = c.LeaseID()
	}
	if c.projectID == "" || c.RunID() == "" || workerSessionID == "" || runAuthority == "" || leaseAuthority == "" {
		return nil, nil, newActivationError(
			ActivationErrorDurabilityUnavailable,
			"durable sleep requires project, run, worker-session, run, and lease authority",
			"",
			0,
			nil,
		)
	}

	request := &pb.BeginActivationRequest{
		ProjectId:                  c.projectID,
		RunId:                      c.RunID(),
		ParentActivationId:         c.stepParentID(),
		Kind:                       pb.ActivationKind_ACTIVATION_KIND_TIMER,
		StableKey:                  timerKey,
		InputDigest:                inputDigest[:],
		DefinitionDigest:           cloneBytes(definitionDigest),
		RecoveryPolicy:             pb.ActivationRecoveryPolicy_ACTIVATION_RECOVERY_POLICY_DURABLE_STEPS,
		WorkerSessionId:            workerSessionID,
		RunAuthority:               []byte(runAuthority),
		LeaseAuthority:             []byte(leaseAuthority),
		DisplayName:                timerKey,
		DisplayParentCorrelationId: c.displayParentCorrelationID(),
		InputData: activationInputData(map[string]any{
			"delay_ms":  delayMS,
			"timer_key": timerKey,
		}),
	}
	begin, err := c.activationWriter.BeginActivation(c, request)
	if err != nil {
		return nil, nil, err
	}
	if expectedID := c.sleepID(timerKey); begin.GetActivationId() != expectedID {
		c.shared.activity.settledIfAdmitted(begin)
		return nil, nil, newActivationError(
			ActivationErrorUnknownOutcome,
			fmt.Sprintf("runtime returned activation ID %q, want %q", begin.GetActivationId(), expectedID),
			begin.GetActivationId(),
			begin.GetAttempt(),
			nil,
		)
	}
	return begin, request, nil
}

// waitForSleep waits out a pause that beginSleep admitted, or returns the
// suspension that ends this attempt of the run.
func (c *Context) waitForSleep(begin *pb.BeginActivationResponse, request *pb.BeginActivationRequest, duration time.Duration) error {
	defer c.shared.activity.settledIfAdmitted(begin)
	timerKey, delayMS := request.GetStableKey(), durableSleepDelayMS(duration)
	// A timer that completed in process before a restart replays as finished.
	if begin.GetOutcome() == pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY {
		c.recordFinishedSleep(timerKey, begin.GetActivationId(), true)
		return nil
	}
	if begin.GetOutcome() != pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE {
		return activationBeginDecisionError(begin, "sleep")
	}
	if begin.GetAttempt() == 0 || len(begin.GetFenceToken()) == 0 {
		return newActivationError(
			ActivationErrorUnknownOutcome,
			"EXECUTE receipt is missing fenced authority",
			begin.GetActivationId(),
			begin.GetAttempt(),
			nil,
		)
	}

	// Suspending releases the lease other steps run under: they could never
	// finish, and the resumed run would wait on them forever. So the timer runs
	// here while they do, and only what is left then goes back to the runtime.
	activity := c.shared.activity
	own := append(slices.Clip(c.enclosingActivations), begin.GetActivationId())
	remaining, waited, err := activity.waitForOthers(c, own, time.Now().Add(duration))
	if err != nil {
		return err
	}
	if remaining == 0 {
		return c.completeTimerInProcess(timerKey, begin, delayMS)
	}
	suspendMS := delayMS
	if waited {
		suspendMS = max(remaining.Milliseconds(), 1)
	}
	continuation, err := c.sleepContinuation()
	if err != nil {
		return err
	}
	return &durableSleepSuspensionError{suspension: &pb.WorkerSuspension{
		ActivationId:     begin.GetActivationId(),
		Attempt:          begin.GetAttempt(),
		FenceToken:       cloneBytes(begin.GetFenceToken()),
		TimerKey:         timerKey,
		InputDigest:      request.GetInputDigest(),
		DefinitionDigest: cloneBytes(request.GetDefinitionDigest()),
		Continuation:     continuation,
		DelayMs:          suspendMS,
	}}
}

func activationBeginDecisionError(begin *pb.BeginActivationResponse, kind string) error {
	switch begin.GetOutcome() {
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_WAIT:
		return newActivationError(ActivationErrorContended, kind+" activation is already executing", begin.GetActivationId(), begin.GetAttempt(), nil)
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CONFLICT:
		return newActivationError(ActivationErrorNondeterministicReplay, "stable "+kind+" key was reused with different durable semantics", begin.GetActivationId(), begin.GetAttempt(), nil)
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CANCELLED:
		return newActivationError(ActivationErrorCancelled, kind+" activation was cancelled", begin.GetActivationId(), begin.GetAttempt(), nil)
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_UNKNOWN_OUTCOME:
		return newActivationError(ActivationErrorUnknownOutcome, kind+" activation has an unknown outcome", begin.GetActivationId(), begin.GetAttempt(), nil)
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY:
		return newActivationError(ActivationErrorUnknownOutcome, kind+" activation unexpectedly returned a terminal replay", begin.GetActivationId(), begin.GetAttempt(), nil)
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_INJECTED_FAULT:
		// A fault takes only steps and tool calls.
		return newActivationError(ActivationErrorUnknownOutcome, kind+" activation was answered with an injected fault", begin.GetActivationId(), begin.GetAttempt(), nil)
	default:
		return newActivationError(ActivationErrorUnknownOutcome, "runtime returned an unspecified "+kind+" activation decision", begin.GetActivationId(), begin.GetAttempt(), nil)
	}
}

func (c *Context) sleepContinuation() ([]byte, error) {
	continuation := map[string]any{
		"workflow_correlation_id": c.componentCorrelationID(),
	}
	if completed := c.completedStepsJSON(); completed != "" {
		continuation["completed_steps"] = json.RawMessage(completed)
	}
	// The runtime drops user_response when the timer fires, so answers given
	// before the sleep reach the resumed run only through here.
	if answers := c.userResponsesJSON(); answers != "" {
		continuation["step_events"] = json.RawMessage(answers)
	}
	payload, err := json.Marshal(continuation)
	if err != nil {
		return nil, fmt.Errorf("agnt5: encode durable sleep continuation: %w", err)
	}
	return payload, nil
}

type durableContinuation struct {
	CompletedSteps        json.RawMessage `json:"completed_steps"`
	StepEvents            json.RawMessage `json:"step_events"`
	WorkflowCorrelationID string          `json:"workflow_correlation_id"`
}

func decodeDurableContinuation(metadata map[string]string) (durableContinuation, bool) {
	var continuation durableContinuation
	encoded := metadata["continuation_b64"]
	if encoded == "" {
		return continuation, false
	}
	decoded, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return continuation, false
	}
	if err := json.Unmarshal(decoded, &continuation); err != nil {
		return continuation, false
	}
	return continuation, true
}

func mergeDurableContinuation(metadata map[string]string) map[string]string {
	out := cloneStringMap(metadata)
	continuation, ok := decodeDurableContinuation(out)
	if !ok {
		return out
	}
	if out["completed_steps"] == "" && len(continuation.CompletedSteps) > 0 {
		out["completed_steps"] = string(continuation.CompletedSteps)
	}
	if out["workflow_correlation_id"] == "" {
		out["workflow_correlation_id"] = continuation.WorkflowCorrelationID
	}
	return out
}
