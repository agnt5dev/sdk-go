package agnt5

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

func runDelegatedChild(
	ctx *Context,
	target *Agent,
	input AgentInput,
	joinPolicy ChildJoinPolicy,
) (AgentResult, error) {
	return runChildAgent(ctx, target, input, joinPolicy, false)
}

const childFailedCode = "CHILD_FAILED"

// recordedChildFailure returns the error a child agent ended with on an
// earlier attempt, or nil when the record isn't the child's own failure.
func recordedChildFailure(begin *pb.BeginActivationResponse, targetName string) error {
	receipt := begin.GetUnknownOutcome()
	if receipt.GetErrorCode() == toolCannotPauseCode {
		return delegatedAgentCannotPause(targetName)
	}
	if receipt.GetErrorCode() != childFailedCode {
		return nil
	}
	payload, err := inlineActivationBytes(receipt.GetErrorData())
	if err != nil {
		return nil
	}
	var recorded struct {
		Message string `json:"message"`
	}
	if json.Unmarshal(payload, &recorded) != nil || recorded.Message == "" {
		return nil
	}
	return errors.New(recorded.Message)
}

// runChildAgent runs target as one durable child of the current run.
// failureIsResult is for a caller that handles the child's error and carries
// on, as an agent does when it hands the error to its model. The failure is
// then final: a resumed run gets the same error instead of running the child
// again, and a required child that failed doesn't hold the run open.
func runChildAgent(
	ctx *Context,
	target *Agent,
	input AgentInput,
	joinPolicy ChildJoinPolicy,
	failureIsResult bool,
) (AgentResult, error) {
	if ctx.Metadata(durableActivationV1Capability) != "true" {
		return target.Run(ctx, input)
	}
	if ctx.activationWriter == nil {
		return AgentResult{}, newActivationError(
			ActivationErrorDurabilityUnavailable,
			"runtime negotiated durable_activation_v1 but no activation writer is configured",
			"",
			0,
			nil,
		)
	}
	protoJoinPolicy, err := childJoinPolicyProto(joinPolicy)
	if err != nil {
		return AgentResult{}, err
	}
	parentDefinition, err := activationDefinitionDigestFromContext(ctx)
	if err != nil {
		return AgentResult{}, err
	}
	childDefinition := childActivationDefinitionDigest(parentDefinition, target.Name)
	canonicalInput, err := canonicalActivationValue(map[string]any{
		"agent":   target.Name,
		"message": input.Message,
		"history": input.Messages,
	})
	if err != nil {
		return AgentResult{}, err
	}
	inputDigest := sha256.Sum256(canonicalInput)
	stableKey := ctx.childActivationKey(target)
	parentID := parentActivationID(ctx)
	expectedID := activationID(
		ctx.projectID,
		ctx.RunID(),
		parentID,
		pb.ActivationKind_ACTIVATION_KIND_CHILD,
		stableKey,
	)
	suffix := strings.TrimPrefix(expectedID, "actv1_")
	childSessionID := ctx.Metadata("session_id")
	if childSessionID == "" {
		childSessionID = "session_" + suffix
	}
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
		return AgentResult{}, newActivationError(
			ActivationErrorDurabilityUnavailable,
			"durable child activation requires project, run, worker-session, run, and lease authority",
			"",
			0,
			nil,
		)
	}
	// The runtime starts a child only under an active parent. A step recorded
	// with one write after it runs isn't active yet, so it records its start
	// first.
	if err := ctx.shared.recordStartBeforeChild(ctx, parentID); err != nil {
		return AgentResult{}, &unrecordedToolCallError{err}
	}
	begin, err := ctx.activationWriter.BeginActivation(ctx, &pb.BeginActivationRequest{
		ProjectId:          ctx.projectID,
		RunId:              ctx.RunID(),
		ParentActivationId: parentID,
		Kind:               pb.ActivationKind_ACTIVATION_KIND_CHILD,
		StableKey:          stableKey,
		InputDigest:        inputDigest[:],
		DefinitionDigest:   cloneBytes(childDefinition),
		RecoveryPolicy:     pb.ActivationRecoveryPolicy_ACTIVATION_RECOVERY_POLICY_DURABLE_STEPS,
		WorkerSessionId:    workerSessionID,
		RunAuthority:       []byte(runAuthority),
		LeaseAuthority:     []byte(leaseAuthority),
		Child: &pb.ChildActivationLinkage{
			ChildKey:              stableKey,
			ChildRunId:            "child_" + suffix,
			ChildSessionId:        childSessionID,
			ChildDefinitionDigest: cloneBytes(childDefinition),
			JoinPolicy:            protoJoinPolicy,
		},
		DisplayName:                target.Name,
		DisplayParentCorrelationId: ctx.displayParentCorrelationID(),
		InputData: activationInputData(map[string]any{
			"agent":   target.Name,
			"message": input.Message,
		}),
	})
	if err != nil {
		return AgentResult{}, &unrecordedToolCallError{err}
	}
	// Every way out ends this activation's count, including an output that can't be encoded.
	defer ctx.shared.activity.settledIfAdmitted(begin)
	if begin.GetActivationId() != expectedID {
		return AgentResult{}, &unrecordedToolCallError{newActivationError(
			ActivationErrorUnknownOutcome,
			fmt.Sprintf("runtime returned child activation ID %q, want %q", begin.GetActivationId(), expectedID),
			begin.GetActivationId(),
			begin.GetAttempt(),
			nil,
		)}
	}
	if begin.GetOutcome() != pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE {
		ctx.shared.skippedEarlierStep(0)
	}
	// These say the child can't go ahead now, not how it ended.
	switch begin.GetOutcome() {
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_WAIT,
		pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CONFLICT,
		pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CANCELLED,
		pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_INJECTED_FAULT:
		return AgentResult{}, &unrecordedToolCallError{activationBeginDecisionError(begin, "child")}
	}
	if begin.GetOutcome() == pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY {
		payload, payloadErr := inlineActivationBytes(begin.GetReplayResult())
		if payloadErr != nil {
			return AgentResult{}, payloadErr
		}
		var replayed AgentResult
		if err := json.Unmarshal(payload, &replayed); err != nil {
			return AgentResult{}, fmt.Errorf("agnt5: decode replayed child %q: %w", target.Name, err)
		}
		return replayed, nil
	}
	if begin.GetOutcome() != pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE {
		if failureIsResult {
			if recorded := recordedChildFailure(begin, target.Name); recorded != nil {
				return AgentResult{}, recorded
			}
		}
		return AgentResult{}, activationBeginDecisionError(begin, "child")
	}
	if begin.GetAttempt() == 0 || len(begin.GetFenceToken()) == 0 {
		return AgentResult{}, &unrecordedToolCallError{newActivationError(
			ActivationErrorUnknownOutcome,
			"child EXECUTE receipt is missing fenced authority",
			begin.GetActivationId(),
			begin.GetAttempt(),
			nil,
		)}
	}
	execution := ActivationExecution{
		ActivationID:   begin.GetActivationId(),
		Attempt:        begin.GetAttempt(),
		IdempotencyKey: "agnt5:" + begin.GetActivationId(),
	}
	// The CHILD activation record is the child agent's lifecycle boundary:
	// the runtime journals agent.started/completed/failed for it, and the
	// child's iteration events parent to the activation ID.
	childCtx := ctx.withActivationExecution(execution)
	childCtx.managedAgent = target.Name
	childCtx.cannotPause = delegatedAgentCannotPause(target.Name)
	startedAt := time.Now()
	result, childErr := target.Run(childCtx, input)
	if childErr != nil {
		errorCode := childFailedCode
		if failureIsResult && errors.Is(childErr, ErrToolCannotPause) {
			errorCode = toolCannotPauseCode
		}
		// A child that stopped because a tool call of its own couldn't be
		// confirmed has no result yet. The caller stops too, and a resumed run
		// must be able to run the child again to finish it.
		var unrecorded *unrecordedToolCallError
		final := failureIsResult && !errors.As(childErr, &unrecorded)
		errorData, _ := json.Marshal(map[string]string{
			"message": childErr.Error(),
			"type":    fmt.Sprintf("%T", childErr),
		})
		failed, failErr := ctx.activationWriter.FailActivation(ctx, &pb.FailActivationRequest{
			ProjectId:                ctx.projectID,
			RunId:                    ctx.RunID(),
			ActivationId:             begin.GetActivationId(),
			Attempt:                  begin.GetAttempt(),
			FenceToken:               cloneBytes(begin.GetFenceToken()),
			ErrorCode:                errorCode,
			ErrorData:                inlineActivationPayload(errorData),
			Retryable:                !final,
			ExternalOutcomeCertainty: pb.ActivationExternalOutcomeCertainty_ACTIVATION_EXTERNAL_OUTCOME_CERTAINTY_UNKNOWN,
			LatencyMs:                time.Since(startedAt).Milliseconds(),
		})
		if failErr != nil {
			return AgentResult{}, &unrecordedToolCallError{fmt.Errorf("agnt5: record child %q failure: %w (child error: %v)", target.Name, failErr, childErr)}
		}
		if !failed.GetAccepted() || failed.GetActivationId() != begin.GetActivationId() || failed.GetAttempt() != begin.GetAttempt() {
			return AgentResult{}, &unrecordedToolCallError{newActivationError(
				ActivationErrorUnknownOutcome,
				"runtime returned an invalid child failure receipt",
				begin.GetActivationId(),
				begin.GetAttempt(),
				childErr,
			)}
		}
		return AgentResult{}, childErr
	}
	payload, err := json.Marshal(result)
	if err != nil {
		return AgentResult{}, fmt.Errorf("agnt5: encode child %q output: %w", target.Name, err)
	}
	outputDigest := sha256.Sum256(payload)
	completed, err := ctx.activationWriter.CompleteActivation(ctx, &pb.CompleteActivationRequest{
		ProjectId:    ctx.projectID,
		RunId:        ctx.RunID(),
		ActivationId: begin.GetActivationId(),
		Attempt:      begin.GetAttempt(),
		FenceToken:   cloneBytes(begin.GetFenceToken()),
		Output:       inlineActivationPayload(payload),
		OutputDigest: outputDigest[:],
		Usage:        &pb.ActivationUsage{LatencyMs: time.Since(startedAt).Milliseconds()},
	})
	if err != nil {
		return AgentResult{}, &unrecordedToolCallError{err}
	}
	if !completed.GetAccepted() || completed.GetActivationId() != begin.GetActivationId() || completed.GetAttempt() != begin.GetAttempt() {
		return AgentResult{}, &unrecordedToolCallError{newActivationError(
			ActivationErrorUnknownOutcome,
			"runtime returned an invalid child completion receipt",
			begin.GetActivationId(),
			begin.GetAttempt(),
			nil,
		)}
	}
	return result, nil
}
