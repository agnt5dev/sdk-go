package agnt5

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

const (
	durableActivationV1Capability      = "durable_activation_v1"
	durableSuspensionV1Capability      = "durable_suspension_v1"
	resumeStateByReferenceV1Capability = "resume_state_by_reference_v1"
	// stepScopedQuestionsV1Capability says two things, so that a runtime can let a
	// question inside a step be answered. The start of every step around a
	// question is recorded before the run pauses; if it can't be, nothing is asked.
	// And questions are numbered within their step, so in a run that began with
	// this, one asked after another never gets the other's answer, also when the
	// resumed run skips a step that asked. It says less in four cases. Questions
	// asked at the same time in one step are numbered as they come. A step without
	// a key that a step with retries calls from a goroutine asks again in each
	// try, and a resumed run can read its first answer. When a worker is lost after
	// a try failed and before the run pauses, another question in the same place can
	// get the answer from before that failure. And the changelog's upgrade notes
	// list the runs from earlier versions that it doesn't hold for.
	stepScopedQuestionsV1Capability     = "step_scoped_questions_v1"
	activationArtifactSHA256Metadata    = "activation_artifact_sha256"
	activationDefinitionVersionMetadata = "activation_definition_version"
	activationDefinitionConfigMetadata  = "activation_definition_config"
	deploymentArtifactIdentityDomain    = "agnt5.deployment-artifact.v1\x00"
)

// RecoveryPolicy controls how interrupted durable work is settled.
type RecoveryPolicy string

const (
	RecoveryPolicyIdempotentRetry RecoveryPolicy = "idempotent_retry"
	RecoveryPolicyDurableSteps    RecoveryPolicy = "durable_steps"
	RecoveryPolicyUnknownOutcome  RecoveryPolicy = "unknown_outcome"
	RecoveryPolicyCompensate      RecoveryPolicy = "compensate"
	RecoveryPolicyFail            RecoveryPolicy = "fail"
)

// ChildJoinPolicy controls whether a delegated child blocks parent success.
type ChildJoinPolicy string

const (
	ChildJoinPolicyRequired ChildJoinPolicy = "required"
	ChildJoinPolicyDetached ChildJoinPolicy = "detached"
)

func childJoinPolicyProto(policy ChildJoinPolicy) (pb.ChildJoinPolicy, error) {
	switch policy {
	case ChildJoinPolicyRequired:
		return pb.ChildJoinPolicy_CHILD_JOIN_POLICY_REQUIRED, nil
	case ChildJoinPolicyDetached:
		return pb.ChildJoinPolicy_CHILD_JOIN_POLICY_DETACHED, nil
	default:
		return pb.ChildJoinPolicy_CHILD_JOIN_POLICY_UNSPECIFIED, fmt.Errorf("agnt5: unsupported child join policy %q", policy)
	}
}

// ActivationExecution is exposed while one durable unit is running.
type ActivationExecution struct {
	ActivationID   string
	Attempt        uint32
	IdempotencyKey string
}

func recoveryPolicyProto(policy RecoveryPolicy) (pb.ActivationRecoveryPolicy, error) {
	switch policy {
	case RecoveryPolicyIdempotentRetry:
		return pb.ActivationRecoveryPolicy_ACTIVATION_RECOVERY_POLICY_IDEMPOTENT_RETRY, nil
	case RecoveryPolicyDurableSteps:
		return pb.ActivationRecoveryPolicy_ACTIVATION_RECOVERY_POLICY_DURABLE_STEPS, nil
	case RecoveryPolicyUnknownOutcome:
		return pb.ActivationRecoveryPolicy_ACTIVATION_RECOVERY_POLICY_UNKNOWN_OUTCOME, nil
	case RecoveryPolicyCompensate:
		return pb.ActivationRecoveryPolicy_ACTIVATION_RECOVERY_POLICY_COMPENSATE, nil
	case RecoveryPolicyFail:
		return pb.ActivationRecoveryPolicy_ACTIVATION_RECOVERY_POLICY_FAIL, nil
	default:
		return pb.ActivationRecoveryPolicy_ACTIVATION_RECOVERY_POLICY_UNSPECIFIED, fmt.Errorf("agnt5: unsupported recovery policy %q", policy)
	}
}

type activationPlan struct {
	stableKey        string
	inputDigest      []byte
	definitionDigest []byte
	input            any
	// numbered says the key ends in a count of the calls before it, not in a
	// key of the caller's.
	numbered bool
	// earlierKey is the key a version without durable steps gave the step, if
	// this attempt skipped none before it, and earlierNumber the count in it.
	// It is empty for what such a version didn't have.
	earlierKey    string
	earlierNumber int
}

// activationInputDataLimit caps the display-oriented input_data carried on
// BeginActivation; the digest, not this payload, binds the activation identity.
const activationInputDataLimit = 64 << 10

// activationInputData encodes the human-readable input for an activation's
// journal record. Oversized or unencodable inputs collapse to a small marker so
// the record is still written.
func activationInputData(value any) []byte {
	payload, err := json.Marshal(value)
	if err != nil {
		payload, _ = json.Marshal(map[string]any{"encode_error": err.Error()})
		return payload
	}
	if len(payload) > activationInputDataLimit {
		payload, _ = json.Marshal(map[string]any{"truncated": true, "bytes": len(payload)})
	}
	return payload
}

func activationPlanForStep(ctx *Context, stableKey string, input any) (activationPlan, bool, error) {
	if err := ctx.durableStepsRefused(); err != nil {
		return activationPlan{}, false, err
	}
	if ctx.Metadata(durableActivationV1Capability) != "true" {
		return activationPlan{}, false, nil
	}
	if ctx.activationWriter == nil {
		return activationPlan{}, true, newActivationError(
			ActivationErrorDurabilityUnavailable,
			"runtime negotiated durable_activation_v1 but no activation writer is configured",
			"",
			0,
			nil,
		)
	}
	canonicalInput, err := canonicalActivationValue(input)
	if err != nil {
		return activationPlan{}, true, newActivationError(ActivationErrorInvalidArgument, err.Error(), "", 0, err)
	}
	definitionDigest, err := activationDefinitionDigestFromContext(ctx)
	if err != nil {
		return activationPlan{}, true, err
	}
	inputDigest := sha256.Sum256(canonicalInput)
	return activationPlan{
		stableKey:        stableKey,
		inputDigest:      inputDigest[:],
		definitionDigest: definitionDigest,
		input:            input,
	}, true, nil
}

func (w *Worker) protocolRegistrationCapabilities() (supported, required []string) {
	if w.durableActivationMode != DurableActivationDisabled {
		supported = []string{durableActivationV1Capability, durableSuspensionV1Capability, resumeStateByReferenceV1Capability, stepScopedQuestionsV1Capability}
		if w.durableActivationMode == DurableActivationRequired {
			required = []string{durableActivationV1Capability}
		}
	}
	if pullCompletionLifecycleAdvertised() {
		supported = append(supported, pullCompletionLifecycleV1Capability)
	}
	supported = append(supported, serverSlotScalingV1Capability, leaseRevocationsV1Capability, savedDataEnvironmentV1Capability)
	if w.durableActivationMode != DurableActivationDisabled && activationWritesAdvertised() {
		supported = append(supported, activationWritesV1Capability)
	}
	return supported, required
}

func (w *Worker) applyProtocolNegotiation(runtimeSupported, runtimeRequired []string) error {
	workerSupported, _ := w.protocolRegistrationCapabilities()
	for _, required := range runtimeRequired {
		if !stringSliceContains(workerSupported, required) {
			return newActivationError(
				ActivationErrorDurabilityUnavailable,
				"runtime requires unsupported worker protocol capability: "+required,
				"",
				0,
				nil,
			)
		}
	}
	enabled := stringSliceContains(runtimeSupported, durableActivationV1Capability) &&
		stringSliceContains(workerSupported, durableActivationV1Capability)
	suspensionEnabled := stringSliceContains(runtimeSupported, durableSuspensionV1Capability) &&
		stringSliceContains(workerSupported, durableSuspensionV1Capability)
	definitionReason := ""
	artifact, artifactDerived := "", false
	if enabled {
		artifact, artifactDerived, definitionReason = w.activationArtifact()
		enabled = definitionReason == ""
	}
	// The runtime offers durable steps and only this worker's settings stand
	// in the way. Its own checkpoints don't survive a restart, so steps and
	// pauses are refused. A runtime that offers none keeps the old checkpoints:
	// nothing the worker's owner can set would change that.
	refusal := definitionReason
	if w.durableActivationMode == DurableActivationDisabled && stringSliceContains(runtimeSupported, durableActivationV1Capability) {
		refusal = "durable steps are turned off for this worker; remove " + envDurableActivationMode +
			"=" + string(DurableActivationDisabled) + " or the WithDurableActivationMode option"
	}
	if w.durableActivationMode == DurableActivationRequired && !enabled {
		message := "worker requires durable_activation_v1 but the runtime did not negotiate it"
		if definitionReason != "" {
			message = "worker requires durable_activation_v1 but " + definitionReason
		}
		return newActivationError(
			ActivationErrorDurabilityUnavailable,
			message,
			"",
			0,
			nil,
		)
	}
	reason := ""
	if w.durableActivationMode == DurableActivationPreferred && !enabled {
		if definitionReason != "" {
			reason = definitionReason + "; until then, steps and pauses fail on this worker"
		} else {
			reason = "runtime did not advertise durable_activation_v1; legacy checkpoints remain enabled"
		}
	}
	// Leaving step results out of a pause is safe only when resume replays
	// them through activations, so it needs durable activations too.
	resumeByReferenceEnabled := enabled &&
		stringSliceContains(runtimeSupported, resumeStateByReferenceV1Capability) &&
		stringSliceContains(workerSupported, resumeStateByReferenceV1Capability)
	pullLifecycleEnabled := stringSliceContains(runtimeSupported, pullCompletionLifecycleV1Capability) &&
		stringSliceContains(workerSupported, pullCompletionLifecycleV1Capability)
	serverSlotScalingEnabled := stringSliceContains(runtimeSupported, serverSlotScalingV1Capability) &&
		stringSliceContains(workerSupported, serverSlotScalingV1Capability)
	// Step writes replace activation calls, so they need durable activations.
	activationWritesEnabled := enabled &&
		stringSliceContains(runtimeSupported, activationWritesV1Capability) &&
		stringSliceContains(workerSupported, activationWritesV1Capability)
	w.protocolMu.Lock()
	previousReason, previousRefusal := w.durableActivationWhy, w.durableRefusal
	w.durableActivationOn = enabled
	w.durableSuspensionOn = enabled && suspensionEnabled
	w.resumeByReferenceOn = resumeByReferenceEnabled
	w.durableActivationWhy = reason
	w.durableRefusal = refusal
	w.activationArtifactID = artifact
	w.activationArtifactDerived = artifactDerived
	w.pullLifecycleOn = pullLifecycleEnabled
	w.serverSlotScalingOn = serverSlotScalingEnabled
	w.activationWritesOn = activationWritesEnabled
	w.protocolMu.Unlock()
	if activationWritesEnabled {
		// A session that offers step writes gets them back, after a runtime
		// that didn't serve them turned them off for the worker.
		for _, writer := range []any{w.checkpointWriter, w.eventWriter} {
			if resetter, ok := writer.(interface{ resetActivationWrites() }); ok {
				resetter.resetActivationWrites()
			}
		}
	}
	if reason != "" && reason != previousReason {
		fmt.Fprintf(os.Stderr, "[WARN] agnt5 durable activation degraded: %s\n", reason)
	} else if reason == "" && refusal != "" && refusal != previousRefusal {
		fmt.Fprintf(os.Stderr, "[WARN] agnt5 steps and pauses fail on this worker: %s\n", refusal)
	}
	return nil
}

// activationArtifact returns the identity of the code this worker runs: the
// configured one, or else the one its deployment ID gives, as the other SDKs
// do. The deployment ID is read here, not when the worker is made, because a
// customer-hosted worker learns it when it connects. The third result says why
// there is no usable identity, and how to fix it.
func (w *Worker) activationArtifact() (artifact string, derived bool, problem string) {
	configured := w.metadata[activationArtifactSHA256Metadata]
	if configured == "" {
		digest, ok := derivedArtifactSHA256(w.deploymentID)
		if !ok {
			return "", false, "the worker has no deployment to identify its code by; set " + envDeploymentID +
				" or " + envActivationArtifactSHA256
		}
		return hex.EncodeToString(digest), true, ""
	}
	const unset = "; unset " + envActivationArtifactSHA256 + " (or the WithDurableActivationArtifact option) to use the deployment's own"
	digest, err := decodeSHA256(configured)
	if err != nil {
		return "", false, "the configured activation artifact is not a SHA-256" + unset
	}
	if expected, ok := deploymentArtifactSHA256(w.deploymentID); ok && !bytes.Equal(digest, expected) {
		return "", false, "the configured activation artifact does not match the worker's deployment" + unset
	}
	return configured, false, ""
}

// durableStepsRefusal is why this worker refuses steps and pauses, or empty.
func (w *Worker) durableStepsRefusal() string {
	w.protocolMu.RLock()
	defer w.protocolMu.RUnlock()
	return w.durableRefusal
}

// durableStepsRefused is the error a step or a pause gets on a worker that
// can't record it, instead of running it and forgetting it in a restart.
func (c *Context) durableStepsRefused() error {
	if c.invocation.durableRefusal == "" {
		return nil
	}
	return newActivationError(ActivationErrorDurabilityUnavailable,
		"this worker can't record steps or pauses, so a restart would run them again: "+c.invocation.durableRefusal, "", 0, nil)
}

// deploymentArtifactSHA256 is the artifact identity of a control-plane
// deployment, whose ID is a UUID.
func deploymentArtifactSHA256(deploymentID string) ([]byte, bool) {
	canonical, ok := canonicalUUID(strings.TrimSpace(deploymentID))
	if !ok {
		return nil, false
	}
	return artifactDigest(canonical), true
}

// derivedArtifactSHA256 also takes an ID that isn't a UUID, such as the
// "local" of a self-hosted runtime, which is hashed as written.
func derivedArtifactSHA256(deploymentID string) ([]byte, bool) {
	if digest, ok := deploymentArtifactSHA256(deploymentID); ok {
		return digest, true
	}
	trimmed := strings.TrimSpace(deploymentID)
	if trimmed == "" {
		return nil, false
	}
	return artifactDigest(trimmed), true
}

func artifactDigest(identity string) []byte {
	digest := sha256.Sum256([]byte(deploymentArtifactIdentityDomain + identity))
	return digest[:]
}

// canonicalUUID returns the lowercase hyphenated form of a UUID written in
// that form, without hyphens, in braces, or as a URN: the forms the other SDKs
// read, so one deployment has one identity in all of them.
func canonicalUUID(value string) (string, bool) {
	switch len(value) {
	case 45:
		if !strings.HasPrefix(value, "urn:uuid:") {
			return "", false
		}
		value = value[9:]
	case 38:
		if value[0] != '{' || value[37] != '}' {
			return "", false
		}
		value = value[1:37]
	}
	digits := value
	if len(value) == 36 {
		if value[8] != '-' || value[13] != '-' || value[18] != '-' || value[23] != '-' {
			return "", false
		}
		digits = value[:8] + value[9:13] + value[14:18] + value[19:23] + value[24:]
	}
	raw, err := hex.DecodeString(digits)
	if err != nil || len(raw) != 16 {
		return "", false
	}
	return fmt.Sprintf("%x-%x-%x-%x-%x", raw[:4], raw[4:6], raw[6:8], raw[8:10], raw[10:]), true
}

func (w *Worker) validateActivationArtifactPin(metadata map[string]string) error {
	w.protocolMu.RLock()
	enabled, artifact := w.durableActivationOn, w.activationArtifactID
	w.protocolMu.RUnlock()
	if !enabled {
		return nil
	}
	runArtifact := metadata[activationArtifactSHA256Metadata]
	if runArtifact == "" {
		return nil
	}
	runDigest, runErr := decodeSHA256(runArtifact)
	workerDigest, workerErr := decodeSHA256(artifact)
	if runErr != nil || workerErr != nil || !bytes.Equal(runDigest, workerDigest) {
		return newActivationError(
			ActivationErrorNondeterministicReplay,
			"worker artifact identity does not match the run's pinned deployment artifact",
			"",
			0,
			nil,
		)
	}
	return nil
}

func stringSliceContains(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func (w *Worker) withActivationMetadata(inv Invocation, component Component) Invocation {
	inv.Metadata = w.invocationMetadata(inv)
	w.protocolMu.RLock()
	enabled := w.durableActivationOn
	artifact, derived := w.activationArtifactID, w.activationArtifactDerived
	inv.durableRefusal = w.durableRefusal
	w.protocolMu.RUnlock()
	if enabled {
		inv.Metadata[durableActivationV1Capability] = "true"
		// A run pinned to an artifact keeps its own spelling of it.
		if inv.Metadata[activationArtifactSHA256Metadata] == "" {
			inv.Metadata[activationArtifactSHA256Metadata] = artifact
		}
		inv.mayHaveCheckpoints = derived && inv.continued() && !inv.beganWithDurableSteps()
		inv.noCheckpoints = derived && !inv.mayHaveCheckpoints
		inv.Metadata[activationDefinitionVersionMetadata] = w.serviceVersion
		if componentConfig, err := canonicalActivationValue(component.Config); err == nil {
			inv.Metadata[activationDefinitionConfigMetadata] = string(componentConfig)
		}
	}
	w.protocolMu.RLock()
	durableSuspensionOn := w.durableSuspensionOn
	resumeByReferenceOn := w.resumeByReferenceOn
	activationWritesOn := w.activationWritesOn
	w.protocolMu.RUnlock()
	if durableSuspensionOn {
		inv.Metadata[durableSuspensionV1Capability] = "true"
	}
	// Only this session's negotiation decides it, never a key in run metadata.
	if resumeByReferenceOn {
		inv.Metadata[resumeStateByReferenceV1Capability] = "true"
	} else {
		delete(inv.Metadata, resumeStateByReferenceV1Capability)
	}
	// Steps are written once only on a run the runtime assigned with nothing
	// recorded, and only when this session negotiated it. Neither key is
	// taken from the metadata that arrived: on a pushed request it is the
	// caller's own. The mark comes from the pull job assignment alone.
	delete(inv.Metadata, activationsRecordedMetadata)
	delete(inv.Metadata, activationWritesV1Capability)
	if activationWritesOn && inv.nothingRecorded && inv.Metadata[durableActivationV1Capability] == "true" {
		inv.Metadata[activationWritesV1Capability] = "true"
	}
	return inv
}

func activationDefinitionDigestFromContext(ctx *Context) ([]byte, error) {
	artifact, err := decodeSHA256(ctx.Metadata(activationArtifactSHA256Metadata))
	if err != nil {
		return nil, newActivationError(ActivationErrorDurabilityUnavailable, "activation artifact SHA-256 is unavailable: "+err.Error(), "", 0, err)
	}
	version := ctx.Metadata(activationDefinitionVersionMetadata)
	if version == "" {
		return nil, newActivationError(ActivationErrorDurabilityUnavailable, "activation definition version is unavailable", "", 0, nil)
	}
	config := ctx.Metadata(activationDefinitionConfigMetadata)
	if config == "" {
		config = `["object",[]]`
	}
	if !json.Valid([]byte(config)) {
		return nil, newActivationError(ActivationErrorInvalidArgument, "activation definition config is not valid canonical JSON", "", 0, nil)
	}
	return activationDefinitionDigest(artifact, ctx.ComponentName(), version, []byte(config)), nil
}

func activationDefinitionDigest(artifact []byte, component, version string, canonicalConfig []byte) []byte {
	h := sha256.New()
	h.Write([]byte("agnt5.activation.definition.v1\x00"))
	for _, value := range [][]byte{artifact, []byte(component), []byte(version), []byte(durableActivationV1Capability), canonicalConfig} {
		var length [8]byte
		binary.BigEndian.PutUint64(length[:], uint64(len(value)))
		h.Write(length[:])
		h.Write(value)
	}
	return h.Sum(nil)
}

func childActivationDefinitionDigest(parentDefinition []byte, childName string) []byte {
	h := sha256.New()
	h.Write([]byte("agnt5.activation.child-definition.v1\x00"))
	for _, value := range [][]byte{parentDefinition, []byte(childName)} {
		var length [8]byte
		binary.BigEndian.PutUint64(length[:], uint64(len(value)))
		h.Write(length[:])
		h.Write(value)
	}
	return h.Sum(nil)
}

func parentActivationID(ctx *Context) string {
	if execution, ok := ctx.Activation(); ok {
		return execution.ActivationID
	}
	return ctx.Metadata("parent_activation_id")
}

// activationIDPrefix starts every activation ID.
const activationIDPrefix = "actv1_"

func activationID(projectID, runID, parentID string, kind pb.ActivationKind, stableKey string) string {
	h := sha256.New()
	h.Write([]byte("agnt5.activation.identity.v1\x00"))
	for _, value := range []string{projectID, runID, parentID} {
		var length [8]byte
		binary.BigEndian.PutUint64(length[:], uint64(len([]byte(value))))
		h.Write(length[:])
		h.Write([]byte(value))
	}
	var kindBytes [4]byte
	binary.BigEndian.PutUint32(kindBytes[:], uint32(kind))
	h.Write(kindBytes[:])
	var stableKeyLength [8]byte
	binary.BigEndian.PutUint64(stableKeyLength[:], uint64(len([]byte(stableKey))))
	h.Write(stableKeyLength[:])
	h.Write([]byte(stableKey))
	return activationIDPrefix + base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}

func decodeSHA256(value string) ([]byte, error) {
	if value == "" {
		return nil, fmt.Errorf("value is empty")
	}
	for _, decoder := range []func(string) ([]byte, error){
		hex.DecodeString,
		base64.StdEncoding.DecodeString,
		base64.RawStdEncoding.DecodeString,
		base64.RawURLEncoding.DecodeString,
	} {
		decoded, err := decoder(value)
		if err == nil && len(decoded) == sha256.Size {
			return decoded, nil
		}
	}
	return nil, fmt.Errorf("value must encode exactly 32 bytes")
}

func inlineActivationPayload(data []byte) *pb.ActivationPayload {
	return &pb.ActivationPayload{Value: &pb.ActivationPayload_InlineData{InlineData: cloneBytes(data)}}
}

func inlineActivationBytes(payload *pb.ActivationPayload) ([]byte, error) {
	if payload == nil {
		return nil, newActivationError(ActivationErrorUnknownOutcome, "activation receipt has no payload", "", 0, nil)
	}
	inline, ok := payload.GetValue().(*pb.ActivationPayload_InlineData)
	if !ok {
		return nil, newActivationError(ActivationErrorReferenceRequired, "referenced activation outputs are not supported by this Go SDK version", "", 0, nil)
	}
	return cloneBytes(inline.InlineData), nil
}

func canonicalActivationValue(value any) ([]byte, error) {
	var out bytes.Buffer
	if err := appendCanonicalActivationValue(&out, reflect.ValueOf(value)); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

var (
	activationTimeType      = reflect.TypeOf(time.Time{})
	activationDurationType  = reflect.TypeOf(time.Duration(0))
	activationByteSliceType = reflect.TypeOf([]byte(nil))
)

func appendCanonicalActivationValue(out *bytes.Buffer, value reflect.Value) error {
	if !value.IsValid() {
		out.WriteString(`["null"]`)
		return nil
	}
	for value.Kind() == reflect.Interface || value.Kind() == reflect.Pointer {
		if value.IsNil() {
			out.WriteString(`["null"]`)
			return nil
		}
		value = value.Elem()
	}
	// File and text parts have a fixed cross-SDK form that never holds a
	// file's bytes; see canonicalPart.
	if form, ok := canonicalPart(value); ok {
		return appendCanonicalActivationValue(out, reflect.ValueOf(form))
	}
	if value.Type() == activationTimeType {
		out.WriteString(`["timestamp_ns","`)
		out.WriteString(strconv.FormatInt(value.Interface().(time.Time).UnixNano(), 10))
		out.WriteString(`"]`)
		return nil
	}
	if value.Type() == activationDurationType {
		out.WriteString(`["duration_ns","`)
		out.WriteString(strconv.FormatInt(int64(value.Interface().(time.Duration)), 10))
		out.WriteString(`"]`)
		return nil
	}
	if value.Type() == activationByteSliceType {
		if value.IsNil() {
			out.WriteString(`["null"]`)
			return nil
		}
		out.WriteString(`["bytes","`)
		out.WriteString(base64.RawURLEncoding.EncodeToString(value.Bytes()))
		out.WriteString(`"]`)
		return nil
	}

	switch value.Kind() {
	case reflect.Bool:
		out.WriteString(`["bool",`)
		out.WriteString(strconv.FormatBool(value.Bool()))
		out.WriteByte(']')
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		out.WriteString(`["i64","`)
		out.WriteString(strconv.FormatInt(value.Int(), 10))
		out.WriteString(`"]`)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		out.WriteString(`["u64","`)
		out.WriteString(strconv.FormatUint(value.Uint(), 10))
		out.WriteString(`"]`)
	case reflect.Float32, reflect.Float64:
		floatValue := value.Convert(reflect.TypeOf(float64(0))).Float()
		if math.IsNaN(floatValue) || math.IsInf(floatValue, 0) {
			return fmt.Errorf("agnt5: canonical activation values reject NaN and infinity")
		}
		bits := math.Float64bits(floatValue)
		if floatValue == 0 {
			bits = 0
		}
		out.WriteString(`["f64","`)
		fmt.Fprintf(out, "%016x", bits)
		out.WriteString(`"]`)
	case reflect.String:
		out.WriteString(`["string",`)
		if err := appendCanonicalJSONString(out, value.String()); err != nil {
			return err
		}
		out.WriteByte(']')
	case reflect.Slice, reflect.Array:
		if value.Kind() == reflect.Slice && value.IsNil() {
			out.WriteString(`["null"]`)
			return nil
		}
		out.WriteString(`["array",[`)
		for index := 0; index < value.Len(); index++ {
			if index > 0 {
				out.WriteByte(',')
			}
			if err := appendCanonicalActivationValue(out, value.Index(index)); err != nil {
				return err
			}
		}
		out.WriteString(`]]`)
	case reflect.Map:
		if value.IsNil() {
			out.WriteString(`["null"]`)
			return nil
		}
		if value.Type().Key().Kind() != reflect.String {
			return fmt.Errorf("agnt5: canonical activation objects require string keys")
		}
		keys := value.MapKeys()
		sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
		out.WriteString(`["object",[`)
		for index, key := range keys {
			if index > 0 {
				out.WriteByte(',')
			}
			out.WriteByte('[')
			if err := appendCanonicalJSONString(out, key.String()); err != nil {
				return err
			}
			out.WriteByte(',')
			if err := appendCanonicalActivationValue(out, value.MapIndex(key)); err != nil {
				return err
			}
			out.WriteByte(']')
		}
		out.WriteString(`]]`)
	case reflect.Struct:
		return appendCanonicalStruct(out, value)
	default:
		return fmt.Errorf("agnt5: unsupported canonical activation value type %s", value.Type())
	}
	return nil
}

type canonicalStructField struct {
	name  string
	value reflect.Value
}

func appendCanonicalStruct(out *bytes.Buffer, value reflect.Value) error {
	fields := make([]canonicalStructField, 0, value.NumField())
	typeInfo := value.Type()
	for index := 0; index < value.NumField(); index++ {
		fieldInfo := typeInfo.Field(index)
		if fieldInfo.PkgPath != "" {
			continue
		}
		tag := fieldInfo.Tag.Get("json")
		parts := strings.Split(tag, ",")
		if parts[0] == "-" {
			continue
		}
		name := parts[0]
		if name == "" {
			name = fieldInfo.Name
		}
		fieldValue := value.Field(index)
		// Empty parts are omitted like nil ones, as JSON omits them, so a
		// message decoded from "parts":[] keys the same as a text message.
		emptyParts := fieldValue.Type() == partsType && fieldValue.Len() == 0
		if len(parts) > 1 && slicesContain(parts[1:], "omitempty") && (fieldValue.IsZero() || emptyParts) {
			continue
		}
		fields = append(fields, canonicalStructField{name: name, value: fieldValue})
	}
	sort.Slice(fields, func(i, j int) bool { return fields[i].name < fields[j].name })
	out.WriteString(`["object",[`)
	for index, field := range fields {
		if index > 0 {
			out.WriteByte(',')
		}
		out.WriteByte('[')
		if err := appendCanonicalJSONString(out, field.name); err != nil {
			return err
		}
		out.WriteByte(',')
		if err := appendCanonicalActivationValue(out, field.value); err != nil {
			return err
		}
		out.WriteByte(']')
	}
	out.WriteString(`]]`)
	return nil
}

func slicesContain(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func appendCanonicalJSONString(out *bytes.Buffer, value string) error {
	if !utf8.ValidString(value) {
		return fmt.Errorf("agnt5: canonical activation strings must contain valid UTF-8")
	}
	out.WriteByte('"')
	for _, char := range value {
		switch char {
		case '"', '\\':
			out.WriteByte('\\')
			out.WriteRune(char)
		case '\b':
			out.WriteString(`\b`)
		case '\t':
			out.WriteString(`\t`)
		case '\n':
			out.WriteString(`\n`)
		case '\f':
			out.WriteString(`\f`)
		case '\r':
			out.WriteString(`\r`)
		default:
			if char >= 0 && char <= 0x1f {
				fmt.Fprintf(out, `\u%04x`, char)
			} else {
				out.WriteRune(char)
			}
		}
	}
	out.WriteByte('"')
	return nil
}
