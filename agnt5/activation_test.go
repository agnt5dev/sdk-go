package agnt5

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type recordingActivationWriter struct {
	mu               sync.Mutex
	beginRequests    []*pb.BeginActivationRequest
	completeRequests []*pb.CompleteActivationRequest
	failRequests     []*pb.FailActivationRequest
	beginResponse    *pb.BeginActivationResponse
	completeResponse *pb.CompleteActivationResponse
	failResponse     *pb.FailActivationResponse
	beginOverride    func(*pb.BeginActivationRequest) *pb.BeginActivationResponse
	beginErr         error
	completeErr      error
	failErr          error
}

func (w *recordingActivationWriter) Checkpoint(context.Context, *pb.CheckpointRequest) (*pb.CheckpointResponse, error) {
	return nil, errors.New("legacy checkpoint must not be used after durable_activation_v1 negotiation")
}

func (*recordingActivationWriter) FindByStepKey(context.Context, *pb.FindByStepKeyRequest) (*pb.FindByStepKeyResponse, error) {
	return &pb.FindByStepKeyResponse{}, nil
}

func (w *recordingActivationWriter) BeginActivation(_ context.Context, request *pb.BeginActivationRequest) (*pb.BeginActivationResponse, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.beginRequests = append(w.beginRequests, request)
	if w.beginErr != nil {
		return nil, w.beginErr
	}
	if w.beginOverride != nil {
		if response := w.beginOverride(request); response != nil {
			return response, nil
		}
	}
	if w.beginResponse != nil {
		return w.beginResponse, nil
	}
	return &pb.BeginActivationResponse{
		Outcome:               pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE,
		ActivationId:          activationID(request.GetProjectId(), request.GetRunId(), request.GetParentActivationId(), request.GetKind(), request.GetStableKey()),
		Attempt:               1,
		FenceToken:            []byte("fence-1"),
		AcceptedJournalOffset: 11,
	}, nil
}

func (w *recordingActivationWriter) CompleteActivation(_ context.Context, request *pb.CompleteActivationRequest) (*pb.CompleteActivationResponse, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.completeRequests = append(w.completeRequests, request)
	if w.completeErr != nil {
		return nil, w.completeErr
	}
	if w.completeResponse != nil {
		return w.completeResponse, nil
	}
	return &pb.CompleteActivationResponse{
		Accepted:              true,
		ActivationId:          request.GetActivationId(),
		Attempt:               request.GetAttempt(),
		AcceptedJournalOffset: 12,
	}, nil
}

func (w *recordingActivationWriter) FailActivation(_ context.Context, request *pb.FailActivationRequest) (*pb.FailActivationResponse, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.failRequests = append(w.failRequests, request)
	if w.failErr != nil {
		return nil, w.failErr
	}
	if w.failResponse != nil {
		return w.failResponse, nil
	}
	return &pb.FailActivationResponse{
		Accepted:              true,
		ActivationId:          request.GetActivationId(),
		Attempt:               request.GetAttempt(),
		Status:                pb.ActivationStatus_ACTIVATION_STATUS_UNKNOWN_OUTCOME,
		AcceptedJournalOffset: 12,
	}, nil
}

func newActivationTestContext(writer *recordingActivationWriter) *Context {
	return newContext(context.Background(), Invocation{
		ID:            "invocation-1",
		RunID:         "run-1",
		ComponentName: "workflow",
		ComponentType: ComponentTypeWorkflow,
		LeaseID:       "lease-1",
		Metadata: map[string]string{
			durableActivationV1Capability:       "true",
			activationArtifactSHA256Metadata:    "0lJSBAIElTtKmSY0S/XeONW7020B5x6yW0xopTX5kkg=",
			activationDefinitionVersionMetadata: "v1",
			activationDefinitionConfigMetadata:  `["object",[]]`,
			"worker_session_id":                 "session-1",
		},
	}, writer, "project-1")
}

func TestDurableActivationVectorsMatchFrozenContract(t *testing.T) {
	canonical, err := canonicalActivationValue(map[string]any{
		"name":  "alpha",
		"count": int64(2),
	})
	if err != nil {
		t.Fatalf("canonical value: %v", err)
	}
	if got, want := string(canonical), `["object",[["count",["i64","2"]],["name",["string","alpha"]]]]`; got != want {
		t.Fatalf("canonical value = %s, want %s", got, want)
	}
	inputDigest := sha256Bytes(canonical)
	if got, want := base64.StdEncoding.EncodeToString(inputDigest), "+6akLLE8ses5QeK62PHHkobScg7gWMdae1Zh105nCzM="; got != want {
		t.Fatalf("input digest = %s, want %s", got, want)
	}
	artifact, err := decodeSHA256("0lJSBAIElTtKmSY0S/XeONW7020B5x6yW0xopTX5kkg=")
	if err != nil {
		t.Fatalf("artifact digest: %v", err)
	}
	definition := activationDefinitionDigest(artifact, "workflow", "v1", []byte(`["object",[]]`))
	if got, want := base64.StdEncoding.EncodeToString(definition), "iTziD0lZ9kXRtq7RUj58/nzuTDQQtdgYp+MDNrAGVmw="; got != want {
		t.Fatalf("definition digest = %s, want %s", got, want)
	}
	if got, want := activationID("project-1", "run-1", "parent-1", pb.ActivationKind_ACTIVATION_KIND_STEP, "step/load"), "actv1_9LU0V32sQX2U3CaQSCW37t-WWSvBAe04qTWqTD6mN-w"; got != want {
		t.Fatalf("activation ID = %s, want %s", got, want)
	}
}

func TestStepExecutesOnlyAfterActivationAdmissionAndCompletionAck(t *testing.T) {
	writer := &recordingActivationWriter{}
	ctx := newActivationTestContext(writer)
	called := false

	got, err := Step(ctx, "load", func(*Context) (string, error) {
		called = true
		if len(writer.beginRequests) != 1 {
			t.Fatalf("user code ran before BeginActivation admission")
		}
		return "value", nil
	})
	if err != nil {
		t.Fatalf("step: %v", err)
	}
	if !called || got != "value" {
		t.Fatalf("called=%t output=%q", called, got)
	}
	if len(writer.completeRequests) != 1 || len(writer.failRequests) != 0 {
		t.Fatalf("complete=%d fail=%d", len(writer.completeRequests), len(writer.failRequests))
	}
	begin := writer.beginRequests[0]
	if begin.GetStableKey() != "step:load:0" || len(begin.GetInputDigest()) != 32 || len(begin.GetDefinitionDigest()) != 32 {
		t.Fatalf("begin request: %#v", begin)
	}
	completed := writer.completeRequests[0]
	if string(completed.GetOutput().GetInlineData()) != `"value"` || len(completed.GetOutputDigest()) != 32 {
		t.Fatalf("complete request: %#v", completed)
	}
	// The activation record is the step boundary: no decorative
	// workflow.step.* events are emitted alongside it.
	if gotTypes := eventTypes(ctx.Events()); len(gotTypes) != 0 {
		t.Fatalf("events = %#v, want none", gotTypes)
	}
	if begin.GetDisplayName() != "load" {
		t.Fatalf("display name = %q", begin.GetDisplayName())
	}
	var inputData map[string]any
	if err := json.Unmarshal(begin.GetInputData(), &inputData); err != nil {
		t.Fatalf("input data %q: %v", begin.GetInputData(), err)
	}
	if inputData["step_name"] != "load" || inputData["step_key"] != "step:load:0" {
		t.Fatalf("input data = %#v", inputData)
	}
	if _, ok := inputData["input"]; !ok {
		t.Fatalf("input data is missing the step input: %#v", inputData)
	}
	if completed.GetUsage().GetLatencyMs() < 0 {
		t.Fatalf("completion usage = %#v", completed.GetUsage())
	}
}

func TestStepBodyRunsUnderItsActivation(t *testing.T) {
	writer := &recordingActivationWriter{}
	ctx := newActivationTestContext(writer)

	got, err := Step(ctx, "greet", func(stepCtx *Context) (greetOutput, error) {
		execution, ok := stepCtx.Activation()
		if !ok || execution.ActivationID == "" {
			t.Fatal("step body did not run under the step activation")
		}
		return greetOutput{Message: "hi Ada"}, nil
	})
	if err != nil {
		t.Fatalf("step: %v", err)
	}
	if got.Message != "hi Ada" || len(writer.beginRequests) != 1 || len(writer.completeRequests) != 1 {
		t.Fatalf("output=%#v begin=%d complete=%d", got, len(writer.beginRequests), len(writer.completeRequests))
	}
	// The activation record is the step boundary, so the step adds no events of its own.
	if events := ctx.Events(); len(events) != 0 {
		t.Fatalf("events = %#v", eventTypes(events))
	}
}

func TestDurableStepFailureCarriesLatency(t *testing.T) {
	writer := &recordingActivationWriter{}
	ctx := newActivationTestContext(writer)
	userErr := errors.New("boom")

	_, err := Step(ctx, "load", func(*Context) (string, error) {
		time.Sleep(2 * time.Millisecond)
		return "", userErr
	})
	if !errors.Is(err, userErr) {
		t.Fatalf("step error = %v", err)
	}
	if len(writer.failRequests) != 1 || writer.failRequests[0].GetLatencyMs() < 1 {
		t.Fatalf("fail requests = %#v", writer.failRequests)
	}
	if gotTypes := eventTypes(ctx.Events()); len(gotTypes) != 0 {
		t.Fatalf("events = %#v, want none", gotTypes)
	}
}

func TestStepDoesNotReturnOrMemoizeBeforeCompletionAck(t *testing.T) {
	writer := &recordingActivationWriter{
		completeErr: newActivationError(ActivationErrorUnknownOutcome, "completion acknowledgement was lost", "", 0, context.DeadlineExceeded),
	}
	ctx := newActivationTestContext(writer)

	got, err := Step(ctx, "load", func(*Context) (string, error) { return "value", nil })
	if !errors.Is(err, ErrActivationUnknownOutcome) || got != "" {
		t.Fatalf("output=%q error=%v", got, err)
	}
	if _, ok := ctx.completedStepPayload("step:load:0"); ok {
		t.Fatal("step was memoized before completion acknowledgement")
	}
	if gotTypes := eventTypes(ctx.Events()); len(gotTypes) != 0 {
		t.Fatalf("events = %#v, want none", gotTypes)
	}
}

func TestStepWaitsForAcceptedFailureReceipt(t *testing.T) {
	userErr := errors.New("boom")
	writer := &recordingActivationWriter{}
	ctx := newActivationTestContext(writer)

	_, err := Step(ctx, "load", func(*Context) (string, error) { return "", userErr })
	if !errors.Is(err, userErr) {
		t.Fatalf("step error = %v", err)
	}
	if len(writer.failRequests) != 1 || len(writer.completeRequests) != 0 {
		t.Fatalf("fail=%d complete=%d", len(writer.failRequests), len(writer.completeRequests))
	}
	failed := writer.failRequests[0]
	if failed.GetExternalOutcomeCertainty() != pb.ActivationExternalOutcomeCertainty_ACTIVATION_EXTERNAL_OUTCOME_CERTAINTY_UNKNOWN ||
		failed.GetErrorCode() != "STEP_FAILED" {
		t.Fatalf("failure request: %#v", failed)
	}

	writer = &recordingActivationWriter{
		failErr: newActivationError(ActivationErrorUnknownOutcome, "failure acknowledgement was lost", "", 0, context.DeadlineExceeded),
	}
	ctx = newActivationTestContext(writer)
	_, err = Step(ctx, "load", func(*Context) (string, error) { return "", userErr })
	if !errors.Is(err, ErrActivationUnknownOutcome) {
		t.Fatalf("lost failure acknowledgement error = %v", err)
	}
}

func TestStepReplaySkipsUserCode(t *testing.T) {
	writer := &recordingActivationWriter{}
	ctx := newActivationTestContext(writer)
	activationID := activationID("project-1", "run-1", "", pb.ActivationKind_ACTIVATION_KIND_STEP, "step:load:0")
	writer.beginResponse = &pb.BeginActivationResponse{
		Outcome:               pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY,
		ActivationId:          activationID,
		Attempt:               1,
		ReplayResult:          inlineActivationPayload([]byte(`{"message":"cached"}`)),
		AcceptedJournalOffset: 42,
	}
	called := false

	got, err := Step(ctx, "load", func(*Context) (greetOutput, error) {
		called = true
		return greetOutput{}, nil
	})
	if err != nil {
		t.Fatalf("step: %v", err)
	}
	if called || got.Message != "cached" || len(writer.completeRequests) != 0 {
		t.Fatalf("called=%t output=%#v complete=%d", called, got, len(writer.completeRequests))
	}
	// A replayed begin appends nothing to the journal and the SDK emits
	// nothing for it either.
	if gotTypes := eventTypes(ctx.Events()); len(gotTypes) != 0 {
		t.Fatalf("replay events = %#v, want none", gotTypes)
	}
}

func TestStepRefusesNonExecuteDecisions(t *testing.T) {
	tests := []struct {
		name    string
		outcome pb.BeginActivationOutcome
		modify  func(*pb.BeginActivationResponse)
		target  error
	}{
		{name: "wait", outcome: pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_WAIT, modify: func(response *pb.BeginActivationResponse) {
			response.Wait = &pb.ActivationWaitReceipt{Attempt: 1}
		}, target: ErrActivationContended},
		{name: "conflict", outcome: pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CONFLICT, modify: func(response *pb.BeginActivationResponse) {
			response.Conflict = &pb.ActivationConflictReceipt{Message: "input changed"}
		}, target: ErrNondeterministicReplay},
		{name: "cancelled", outcome: pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CANCELLED, target: ErrActivationCancelled},
		{name: "unknown", outcome: pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_UNKNOWN_OUTCOME, modify: func(response *pb.BeginActivationResponse) {
			response.UnknownOutcome = &pb.ActivationUnknownOutcomeReceipt{ErrorCode: "EXTERNAL_EFFECT_UNKNOWN"}
		}, target: ErrActivationUnknownOutcome},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			writer := &recordingActivationWriter{}
			ctx := newActivationTestContext(writer)
			response := &pb.BeginActivationResponse{
				Outcome:      test.outcome,
				ActivationId: activationID("project-1", "run-1", "", pb.ActivationKind_ACTIVATION_KIND_STEP, "step:load:0"),
				Attempt:      1,
			}
			if test.modify != nil {
				test.modify(response)
			}
			writer.beginResponse = response
			called := false
			_, err := Step(ctx, "load", func(*Context) (string, error) {
				called = true
				return "", nil
			})
			if !errors.Is(err, test.target) || called {
				t.Fatalf("error=%v called=%t", err, called)
			}
		})
	}
}

func TestStepWithKeyUsesExplicitStableIdentity(t *testing.T) {
	writer := &recordingActivationWriter{}
	ctx := newActivationTestContext(writer)
	_, err := StepWithKey(ctx, "load", "item-42", func(*Context) (string, error) { return "value", nil })
	if err != nil {
		t.Fatalf("step with key: %v", err)
	}
	if got := writer.beginRequests[0].GetStableKey(); got != "step:load:item-42" {
		t.Fatalf("stable key = %q", got)
	}
}

func TestActivationRPCErrorUsesTypedRuntimeDetail(t *testing.T) {
	grpcStatus, err := status.New(codes.FailedPrecondition, "text is not the contract").WithDetails(
		&pb.ActivationErrorDetail{
			Code:         pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_NONDETERMINISTIC_REPLAY,
			ActivationId: "actv1_conflict",
			Attempt:      2,
			Message:      "definition changed",
		},
	)
	if err != nil {
		t.Fatalf("status details: %v", err)
	}

	mapped := activationRPCError(context.Background(), "BeginActivation", grpcStatus.Err())
	var activationErr *ActivationError
	if !errors.As(mapped, &activationErr) || activationErr.Code != ActivationErrorNondeterministicReplay ||
		activationErr.ActivationID != "actv1_conflict" || activationErr.Attempt != 2 {
		t.Fatalf("mapped error = %#v", mapped)
	}
}

func TestActivationRPCErrorPreservesRequiredChildRecoveryFailure(t *testing.T) {
	grpcStatus, err := status.New(codes.FailedPrecondition, "text is not the contract").WithDetails(
		&pb.ActivationErrorDetail{
			Code:         pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_REQUIRED_CHILD_UNRESOLVED,
			ActivationId: "actv1_parent",
			Attempt:      3,
			Message:      "required child is still active",
		},
	)
	if err != nil {
		t.Fatalf("status details: %v", err)
	}

	mapped := activationRPCError(context.Background(), "CompleteActivation", grpcStatus.Err())
	var activationErr *ActivationError
	if !errors.As(mapped, &activationErr) || activationErr.Code != ActivationErrorRequiredChildUnresolved ||
		activationErr.ActivationID != "actv1_parent" || activationErr.Attempt != 3 {
		t.Fatalf("mapped error = %#v", mapped)
	}
}

func TestActivationRPCRetryOnlyAcceptsUndecidedStatus(t *testing.T) {
	if !isRetryableActivationRPCError(status.Error(codes.Unavailable, "activation is not yet visible on this replica")) {
		t.Fatal("untyped unavailable status must be retried with the exact activation command")
	}
	for value, name := range pb.ActivationErrorCode_name {
		code := pb.ActivationErrorCode(value)
		want := code == pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_UNKNOWN_WRITE_OUTCOME
		if got := isRetryableActivationRPCError(typedActivationError(t, codes.Unavailable, code)); got != want {
			t.Errorf("%s: retried = %v, want %v", name, got, want)
		}
	}
	if isRetryableActivationRPCError(typedActivationError(t, codes.FailedPrecondition, pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_UNKNOWN_WRITE_OUTCOME)) {
		t.Error("a refusal must not be retried")
	}
	if isRetryableActivationRPCError(status.Error(codes.AlreadyExists, "payload conflict")) {
		t.Fatal("semantic conflicts must not be retried")
	}
}

// typedActivationError is an activation error as the runtime sends it.
func typedActivationError(t *testing.T, grpcCode codes.Code, code pb.ActivationErrorCode) error {
	t.Helper()
	typed, err := status.New(grpcCode, "typed answer").WithDetails(&pb.ActivationErrorDetail{Code: code, Message: "typed answer"})
	if err != nil {
		t.Fatalf("status details: %v", err)
	}
	return typed.Err()
}

func TestWorkerNegotiatesDurableActivationCapability(t *testing.T) {
	preferred := NewWorker("svc", WithDurableActivationArtifact("0lJSBAIElTtKmSY0S/XeONW7020B5x6yW0xopTX5kkg="))
	supported, required := preferred.protocolRegistrationCapabilities()
	if !reflect.DeepEqual(supported, []string{
		durableActivationV1Capability,
		durableSuspensionV1Capability,
		resumeStateByReferenceV1Capability,
		injectedFaultsV1Capability,
		pullCompletionLifecycleV1Capability,
		serverSlotScalingV1Capability,
		leaseRevocationsV1Capability,
		savedDataEnvironmentV1Capability,
		activationWritesV1Capability,
		runStartedOnReceiptCapability,
	}) || len(required) != 0 {
		t.Fatalf("preferred protocols: supported=%v required=%v", supported, required)
	}
	if preferred.pullCompletionLifecycleEnabled() {
		t.Fatal("lifecycle bundling must be off before negotiation")
	}
	if err := preferred.applyProtocolNegotiation(nil, nil); err != nil {
		t.Fatalf("preferred old runtime: %v", err)
	}
	status := preferred.DurableActivationStatus()
	if status.Enabled || !status.Degraded || status.Reason == "" {
		t.Fatalf("preferred old-runtime status: %#v", status)
	}
	if err := preferred.applyProtocolNegotiation([]string{durableActivationV1Capability}, nil); err != nil {
		t.Fatalf("preferred v1 runtime: %v", err)
	}
	status = preferred.DurableActivationStatus()
	if !status.Enabled || status.Degraded {
		t.Fatalf("preferred v1 status: %#v", status)
	}
	if preferred.pullCompletionLifecycleEnabled() {
		t.Fatal("lifecycle bundling requires the runtime to advertise it")
	}
	if err := preferred.applyProtocolNegotiation([]string{
		durableActivationV1Capability,
		pullCompletionLifecycleV1Capability,
		serverSlotScalingV1Capability,
	}, nil); err != nil {
		t.Fatalf("preferred lifecycle runtime: %v", err)
	}
	if !preferred.pullCompletionLifecycleEnabled() {
		t.Fatal("lifecycle bundling must turn on once both sides advertise it")
	}
	t.Setenv(envPullCompletionLifecycle, "disabled")
	if supported, _ := preferred.protocolRegistrationCapabilities(); stringSliceContains(supported, pullCompletionLifecycleV1Capability) {
		t.Fatalf("kill switch must stop advertising the capability: %v", supported)
	}
	t.Setenv(envPullCompletionLifecycle, "")

	requiredWorker := NewWorker(
		"svc",
		WithDurableActivationMode(DurableActivationRequired),
		WithDurableActivationArtifact("0lJSBAIElTtKmSY0S/XeONW7020B5x6yW0xopTX5kkg="),
	)
	supported, required = requiredWorker.protocolRegistrationCapabilities()
	if !reflect.DeepEqual(supported, []string{
		durableActivationV1Capability,
		durableSuspensionV1Capability,
		resumeStateByReferenceV1Capability,
		injectedFaultsV1Capability,
		pullCompletionLifecycleV1Capability,
		serverSlotScalingV1Capability,
		leaseRevocationsV1Capability,
		savedDataEnvironmentV1Capability,
		activationWritesV1Capability,
		runStartedOnReceiptCapability,
	}) ||
		!reflect.DeepEqual(required, []string{durableActivationV1Capability}) {
		t.Fatalf("required protocols: supported=%v required=%v", supported, required)
	}
	if err := requiredWorker.applyProtocolNegotiation(nil, nil); !errors.Is(err, ErrDurabilityUnavailable) {
		t.Fatalf("required old runtime error = %v", err)
	}
	if err := requiredWorker.applyProtocolNegotiation([]string{durableActivationV1Capability}, nil); err != nil {
		t.Fatalf("required v1 runtime: %v", err)
	}

	missingIdentity := NewWorker("svc", WithDurableActivationMode(DurableActivationRequired))
	if err := missingIdentity.applyProtocolNegotiation([]string{durableActivationV1Capability}, nil); !errors.Is(err, ErrDurabilityUnavailable) {
		t.Fatalf("required missing definition identity error = %v", err)
	}

	mismatchedIdentity := NewWorker(
		"svc",
		WithDeploymentID("01234567-89ab-cdef-0123-456789abcdef"),
		WithDurableActivationMode(DurableActivationRequired),
		WithDurableActivationArtifact(strings.Repeat("00", 32)),
	)
	if err := mismatchedIdentity.applyProtocolNegotiation([]string{durableActivationV1Capability}, nil); !errors.Is(err, ErrDurabilityUnavailable) {
		t.Fatalf("required mismatched deployment identity error = %v", err)
	}
}

func TestDeploymentArtifactIdentityMatchesControlPlaneVector(t *testing.T) {
	digest, ok := deploymentArtifactSHA256("01234567-89AB-CDEF-0123-456789ABCDEF")
	if !ok {
		t.Fatal("valid deployment ID was rejected")
	}
	const want = "c51344c186e74ccb1ce5b5f6122362285d9dd3a4b125d442280de1dcacae8c9f"
	if got := hex.EncodeToString(digest); got != want {
		t.Fatalf("deploymentArtifactSHA256() = %q, want %q", got, want)
	}
	if _, ok := deploymentArtifactSHA256("not-a-deployment-id"); ok {
		t.Fatal("invalid deployment ID was accepted")
	}
}

func TestNegotiatedWorkerRejectsRunArtifactMismatch(t *testing.T) {
	worker := NewWorker("svc", WithDurableActivationArtifact(strings.Repeat("11", 32)))
	if err := worker.applyProtocolNegotiation([]string{durableActivationV1Capability}, nil); err != nil {
		t.Fatalf("negotiate: %v", err)
	}
	err := worker.validateActivationArtifactPin(map[string]string{
		activationArtifactSHA256Metadata: strings.Repeat("00", 32),
	})
	var activationErr *ActivationError
	if !errors.As(err, &activationErr) || activationErr.Code != ActivationErrorNondeterministicReplay {
		t.Fatalf("artifact mismatch error = %#v", err)
	}
}

func TestWorkerConfiguresDurableActivationArtifactFromEnvironment(t *testing.T) {
	artifact := "0lJSBAIElTtKmSY0S/XeONW7020B5x6yW0xopTX5kkg="
	t.Setenv(envActivationArtifactSHA256, artifact)

	worker := NewWorker("svc")
	if got := worker.Metadata()[activationArtifactSHA256Metadata]; got != artifact {
		t.Fatalf("activation artifact metadata = %q, want %q", got, artifact)
	}
}

func TestNegotiatedWorkerInvocationCarriesDefinitionIdentity(t *testing.T) {
	worker := NewWorker(
		"svc",
		WithServiceVersion("v1"),
		WithProjectID("project-1"),
		WithDurableActivationArtifact("0lJSBAIElTtKmSY0S/XeONW7020B5x6yW0xopTX5kkg="),
	)
	if err := RegisterWorkflow(worker, "workflow", func(*Context, map[string]any) (string, error) {
		return "ok", nil
	}, WithComponentConfig(map[string]string{"model": "deterministic"})); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := worker.applyProtocolNegotiation([]string{durableActivationV1Capability}, nil); err != nil {
		t.Fatalf("negotiate: %v", err)
	}
	component, ok := worker.registry.Get("workflow")
	if !ok {
		t.Fatal("workflow component missing")
	}
	invocation := worker.withActivationMetadata(Invocation{
		ID:            "inv-1",
		RunID:         "run-1",
		ComponentName: "workflow",
		ComponentType: ComponentTypeWorkflow,
	}, component)
	if invocation.Metadata[durableActivationV1Capability] != "true" ||
		invocation.Metadata[activationDefinitionVersionMetadata] != "v1" ||
		invocation.Metadata[activationArtifactSHA256Metadata] == "" ||
		invocation.Metadata[activationDefinitionConfigMetadata] == "" {
		t.Fatalf("activation metadata: %#v", invocation.Metadata)
	}
}

func sha256Bytes(value []byte) []byte {
	digest := sha256.Sum256(value)
	return digest[:]
}

func TestWorkerNegotiatesResumeStateByReference(t *testing.T) {
	newNegotiated := func(t *testing.T, runtimeSupported ...string) Invocation {
		t.Helper()
		worker := NewWorker("svc", WithDurableActivationArtifact("0lJSBAIElTtKmSY0S/XeONW7020B5x6yW0xopTX5kkg="))
		if supported, _ := worker.protocolRegistrationCapabilities(); !stringSliceContains(supported, resumeStateByReferenceV1Capability) {
			t.Fatalf("worker must advertise %s: %v", resumeStateByReferenceV1Capability, supported)
		}
		if err := worker.applyProtocolNegotiation(runtimeSupported, nil); err != nil {
			t.Fatalf("negotiate: %v", err)
		}
		// A capability key arriving in run metadata never turns the behavior on.
		return worker.withActivationMetadata(Invocation{
			ID:       "inv-1",
			RunID:    "run-1",
			Metadata: map[string]string{resumeStateByReferenceV1Capability: "true"},
		}, Component{})
	}

	on := newNegotiated(t, durableActivationV1Capability, durableSuspensionV1Capability, resumeStateByReferenceV1Capability)
	if on.Metadata[resumeStateByReferenceV1Capability] != "true" {
		t.Fatalf("negotiated invocation metadata = %v", on.Metadata)
	}
	for name, runtimeSupported := range map[string][]string{
		"runtime without the capability": {durableActivationV1Capability, durableSuspensionV1Capability},
		"runtime without activations":    {resumeStateByReferenceV1Capability},
	} {
		off := newNegotiated(t, runtimeSupported...)
		if _, ok := off.Metadata[resumeStateByReferenceV1Capability]; ok {
			t.Fatalf("%s: invocation metadata = %v", name, off.Metadata)
		}
	}

	disabled := NewWorker("svc", WithDurableActivationMode(DurableActivationDisabled))
	if supported, _ := disabled.protocolRegistrationCapabilities(); stringSliceContains(supported, resumeStateByReferenceV1Capability) {
		t.Fatalf("a worker without durable activations must not advertise %s: %v", resumeStateByReferenceV1Capability, supported)
	}
}
