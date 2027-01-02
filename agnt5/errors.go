package agnt5

import (
	"context"
	"errors"
	"fmt"
	"strings"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	ErrComponentNotFound        = errors.New("agnt5: component not found")
	ErrDuplicateComponent       = errors.New("agnt5: duplicate component")
	ErrInvalidComponentName     = errors.New("agnt5: invalid component name")
	ErrNilHandler               = errors.New("agnt5: nil handler")
	ErrNilWorker                = errors.New("agnt5: nil worker")
	ErrMissingRoutingMetadata   = errors.New("agnt5: missing project or deployment routing metadata")
	ErrInvalidStepName          = errors.New("agnt5: invalid step name")
	ErrRegistrationRejected     = errors.New("agnt5: worker registration rejected")
	ErrTransportNotImplemented  = errors.New("agnt5: worker transport not implemented")
	ErrUnexpectedRuntimeMessage = errors.New("agnt5: unexpected runtime message")
	ErrWorkerReplaced           = errors.New("agnt5: worker replaced")
	ErrCoordinatorDraining      = errors.New("agnt5: coordinator draining")
	ErrAgentModelRequired       = errors.New("agnt5: agent model is required")
	ErrAgentMaxTurnsExceeded    = errors.New("agnt5: agent max turns exceeded")
	ErrToolNotFound             = errors.New("agnt5: tool not found")
	ErrMCPTransportClosed       = errors.New("agnt5: MCP transport closed")
	ErrDurabilityUnavailable    = errors.New("agnt5: durable activation unavailable")
	ErrNondeterministicReplay   = errors.New("agnt5: non-deterministic replay")
	ErrStaleActivationAuthority = errors.New("agnt5: stale activation authority")
	ErrActivationCancelled      = errors.New("agnt5: activation cancelled")
	ErrActivationContended      = errors.New("agnt5: activation is already active")
	ErrActivationUnknownOutcome = errors.New("agnt5: activation outcome is unknown")
)

// ActivationErrorCode is stable across the Go SDK and runtime activation protocol.
type ActivationErrorCode string

const (
	ActivationErrorDurabilityUnavailable   ActivationErrorCode = "DURABILITY_UNAVAILABLE"
	ActivationErrorNondeterministicReplay  ActivationErrorCode = "NON_DETERMINISTIC_REPLAY"
	ActivationErrorStaleAuthority          ActivationErrorCode = "STALE_AUTHORITY"
	ActivationErrorCancelled               ActivationErrorCode = "CANCELLED"
	ActivationErrorContended               ActivationErrorCode = "CONTENDED"
	ActivationErrorUnknownOutcome          ActivationErrorCode = "UNKNOWN_OUTCOME"
	ActivationErrorPayloadConflict         ActivationErrorCode = "PAYLOAD_CONFLICT"
	ActivationErrorIllegalTransition       ActivationErrorCode = "ILLEGAL_TRANSITION"
	ActivationErrorInvalidArgument         ActivationErrorCode = "INVALID_ARGUMENT"
	ActivationErrorReferenceRequired       ActivationErrorCode = "REFERENCE_REQUIRED"
	ActivationErrorStateVersionConflict    ActivationErrorCode = "STATE_VERSION_CONFLICT"
	ActivationErrorRequiredChildUnresolved ActivationErrorCode = "REQUIRED_CHILD_UNRESOLVED"
)

// ActivationError preserves a stable correctness error and its durable identity.
type ActivationError struct {
	Code         ActivationErrorCode
	ActivationID string
	Attempt      uint32
	Message      string
	Cause        error

	// recorded says what the runtime holds, when it is the error a step failed
	// with, and triesAgain that the next try of the step around it runs it again.
	recorded   recordedFailure
	triesAgain bool
}

type recordedFailure uint8

const (
	notRecorded recordedFailure = iota
	// recordedByCount is of a version whose later tries counted on.
	recordedByCount
	recordedWithTries
)

func (e *ActivationError) Error() string {
	if e == nil {
		return "agnt5: durable activation error"
	}
	identity := ""
	if e.ActivationID != "" {
		identity = fmt.Sprintf(" activation=%s attempt=%d", e.ActivationID, e.Attempt)
	}
	return fmt.Sprintf("agnt5: durable activation %s%s: %s", e.Code, identity, e.Message)
}

func (e *ActivationError) Unwrap() error { return e.Cause }

func (e *ActivationError) Is(target error) bool {
	if e == nil {
		return false
	}
	switch target {
	case ErrDurabilityUnavailable:
		return e.Code == ActivationErrorDurabilityUnavailable
	case ErrNondeterministicReplay:
		return e.Code == ActivationErrorNondeterministicReplay
	case ErrStaleActivationAuthority:
		return e.Code == ActivationErrorStaleAuthority
	case ErrActivationCancelled:
		return e.Code == ActivationErrorCancelled
	case ErrActivationContended:
		return e.Code == ActivationErrorContended
	case ErrActivationUnknownOutcome:
		return e.Code == ActivationErrorUnknownOutcome
	default:
		return false
	}
}

func newActivationError(code ActivationErrorCode, message, activationID string, attempt uint32, cause error) error {
	return &ActivationError{Code: code, Message: message, ActivationID: activationID, Attempt: attempt, Cause: cause}
}

// unrecordedToolCallError reports a tool call, or a child agent, whose outcome
// the runtime didn't confirm recording. An agent stops on it: a resumed run may
// find another outcome in the journal, so the model must not act on this one.
type unrecordedToolCallError struct{ cause error }

func (e *unrecordedToolCallError) Error() string { return e.cause.Error() }
func (e *unrecordedToolCallError) Unwrap() error { return e.cause }

// clientConnectionClosing is the message gRPC gives a call on a connection
// this process closed. Its code is CANCELLED, but nothing will answer on that
// connection again.
const clientConnectionClosing = "the client connection is closing"

// quorumUnavailableBeforeWrite is how a partition's leader refuses a write when
// too few replicas are reachable. It checks this before it writes anything.
const quorumUnavailableBeforeWrite = "write quorum unavailable before local append"

// isRetryableActivationRPCError reports whether the same request can go again:
// the runtime was unreachable, moving or hung, and didn't decide the call. That
// includes a runtime that can't tell whether the call was recorded, as when a
// partition's new leader can't read the record yet: a repeat gets the recorded
// answer, or is recorded. Every other typed answer is a decision. A
// coordinator whose call to a hung runtime node times out answers CANCELLED,
// the code gRPC also gives a caller that cancelled, so check the caller's own
// context before resending.
func isRetryableActivationRPCError(err error) bool {
	grpcStatus, ok := status.FromError(err)
	if !ok {
		return false
	}
	for _, detail := range grpcStatus.Details() {
		if typed, ok := detail.(*pb.ActivationErrorDetail); ok {
			return grpcStatus.Code() == codes.Unavailable &&
				typed.GetCode() == pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_UNKNOWN_WRITE_OUTCOME
		}
	}
	switch grpcStatus.Code() {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Unknown:
		return true
	case codes.Canceled:
		return !strings.Contains(grpcStatus.Message(), clientConnectionClosing)
	}
	message := strings.ToLower(grpcStatus.Message())
	for _, fragment := range []string{
		"no sequencer available",
		"this node is not the sequencer",
		"stale epoch",
		"future epoch",
		"epoch ahead",
		"not partition owner",
		"partition not writable",
		"quorum not reached",
		quorumUnavailableBeforeWrite,
		"no connected peers for quorum replication",
		"not connected for catch-up",
		"catch-up failed",
	} {
		if strings.Contains(message, fragment) {
			return true
		}
	}
	return false
}

// activationRPCError turns a failed activation call into an ActivationError.
// ctx is the caller's: CANCELLED from a runtime that hung, while the caller
// still waits, means the outcome is unknown, not that the step was cancelled.
func activationRPCError(ctx context.Context, operation string, err error) error {
	grpcStatus, ok := status.FromError(err)
	if !ok {
		return newActivationError(ActivationErrorUnknownOutcome, operation+" failed without a gRPC status", "", 0, err)
	}
	for _, detail := range grpcStatus.Details() {
		activationDetail, ok := detail.(*pb.ActivationErrorDetail)
		if !ok {
			continue
		}
		code := activationErrorCodeFromProto(activationDetail.GetCode())
		return newActivationError(code, activationDetail.GetMessage(), activationDetail.GetActivationId(), activationDetail.GetAttempt(), err)
	}
	code := ActivationErrorUnknownOutcome
	if grpcStatus.Code() == codes.Unimplemented {
		code = ActivationErrorDurabilityUnavailable
	} else if grpcStatus.Code() == codes.Canceled && (ctx.Err() != nil || !isRetryableActivationRPCError(err)) {
		code = ActivationErrorCancelled
	}
	return newActivationError(code, fmt.Sprintf("%s failed without typed activation details: %s", operation, grpcStatus.Message()), "", 0, err)
}

func activationErrorCodeFromProto(code pb.ActivationErrorCode) ActivationErrorCode {
	switch code {
	case pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_NONDETERMINISTIC_REPLAY:
		return ActivationErrorNondeterministicReplay
	case pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_STALE_AUTHORITY:
		return ActivationErrorStaleAuthority
	case pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_UNKNOWN_WRITE_OUTCOME:
		return ActivationErrorUnknownOutcome
	case pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_PAYLOAD_CONFLICT:
		return ActivationErrorPayloadConflict
	case pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_ILLEGAL_TRANSITION:
		return ActivationErrorIllegalTransition
	case pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_REFERENCE_REQUIRED:
		return ActivationErrorReferenceRequired
	case pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_STATE_VERSION_CONFLICT:
		return ActivationErrorStateVersionConflict
	case pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_REQUIRED_CHILD_UNRESOLVED:
		return ActivationErrorRequiredChildUnresolved
	default:
		return ActivationErrorInvalidArgument
	}
}

// ErrInvalidContent reports a message that sets both Content and Parts.
// Put the text in a TextPart instead.
var ErrInvalidContent = errors.New("agnt5: a message has both text content and parts; put the text in a TextPart")

// The Code values of the file part errors, the same in every AGNT5 SDK.
const (
	CodeInvalidDataContent       = "invalid_data_content"
	CodeUnsupportedFunctionality = "unsupported_functionality"
	CodeFileTooLarge             = "file_too_large"
)

// The Limit values of FileTooLargeError.
const (
	// FileLimitPerFile is MaxFileBytes, for one file part.
	FileLimitPerFile = "per-file"
	// FileLimitPerCall is MaxRequestMediaBytes, for all the file parts of
	// one model call.
	FileLimitPerCall = "per-call"
)

// permanentError reports whether err says, through a Retryable method that
// returns false, that it fails the same way on every attempt. Retrying such
// an error only spends attempts and provider quota.
func permanentError(err error) bool {
	// ErrInvalidContent is a plain sentinel with no Retryable method, but a
	// message that sets both Content and Parts fails the same way every time.
	if errors.Is(err, ErrInvalidContent) {
		return true
	}
	var classified interface{ Retryable() bool }
	return errors.As(err, &classified) && !classified.Retryable()
}

// InvalidDataContentError reports a file part whose media type or data
// can't be read: a missing or malformed media type, data that doesn't
// decode, an empty file, both Data and URL set, a URL that isn't http(s),
// or a part that is neither a TextPart nor a FilePart.
type InvalidDataContentError struct {
	Code    string // CodeInvalidDataContent
	Content string // the value that failed
	Message string
}

func (e *InvalidDataContentError) Error() string {
	return "agnt5: invalid data content: " + e.Message
}

// Retryable is false: the same file fails the same way on every attempt.
func (e *InvalidDataContentError) Retryable() bool { return false }

// UnsupportedFunctionalityError reports something the provider, model or
// message role can't take, such as an image on a text-only model. It is
// returned before any provider call, so nothing is dropped silently. Model
// is set when the model is the reason, and empty when the provider or the
// message role is. Provider is a short id, the same in every AGNT5 SDK:
// "openai", "anthropic", "google", "azure-openai", the OpenAI-compatible
// provider's id such as "groq", or "openai-compatible".
type UnsupportedFunctionalityError struct {
	Code          string // CodeUnsupportedFunctionality
	Functionality string
	Provider      string
	Model         string
	ToolName      string
}

func (e *UnsupportedFunctionalityError) Error() string {
	target := e.Provider
	if e.Model != "" {
		target = e.Model + " on " + e.Provider
	}
	return "agnt5: unsupported functionality: " + e.Functionality + " is not supported by " + target
}

// Retryable is false: the same request is refused on every attempt.
func (e *UnsupportedFunctionalityError) Retryable() bool { return false }

// FileTooLargeError reports a file part, or all the file parts of one
// call, over AGNT5's limits: MaxFileBytes per file and
// MaxRequestMediaBytes per call. The AI SDK has no equivalent.
type FileTooLargeError struct {
	Code       string // CodeFileTooLarge
	Limit      string // FileLimitPerFile or FileLimitPerCall
	LimitBytes int
	SizeBytes  int
}

func (e *FileTooLargeError) Error() string {
	return fmt.Sprintf("agnt5: file too large: %d bytes is over the %s limit of %d bytes", e.SizeBytes, e.Limit, e.LimitBytes)
}

// Retryable is false: the file is as large on every attempt.
func (e *FileTooLargeError) Retryable() bool { return false }
