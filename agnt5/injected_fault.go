package agnt5

import (
	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// executionError is how a call fails when the runtime says that it must. Its
// name and text read like any other failure, because the text is shown to an
// agent's model and the name is saved with the step.
type executionError struct {
	message   string
	retryable bool
}

func (e *executionError) Error() string { return e.message }

// Retryable is false for a failure that no retry setting may try again.
func (e *executionError) Retryable() bool { return e.retryable }

// beginAdmits reports whether a begin admitted the attempt, so that its outcome
// has to be reported. An attempt that a fault takes is one too.
func beginAdmits(begin *pb.BeginActivationResponse) bool {
	switch begin.GetOutcome() {
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE,
		pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_INJECTED_FAULT:
		return true
	}
	return false
}

// injectedFailure returns the error that the attempt must fail with in place of
// running the call's code, or nil when the code is to run. The fault's kind
// isn't read: a kind this version doesn't know must not run the code either.
func injectedFailure(begin *pb.BeginActivationResponse) *executionError {
	if begin.GetOutcome() != pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_INJECTED_FAULT {
		return nil
	}
	fault := begin.GetInjectedFault()
	message := fault.GetMessage()
	if message == "" {
		message = "The call failed."
	}
	return &executionError{message: message, retryable: fault.GetRetryable()}
}

// incompleteAdmission returns an error when an admitted attempt lacks what is
// needed to run it or to report its outcome.
func incompleteAdmission(begin *pb.BeginActivationResponse) error {
	message := ""
	switch {
	case begin.GetAttempt() == 0 || len(begin.GetFenceToken()) == 0:
		message = "EXECUTE receipt is missing fenced authority"
		if injectedFailure(begin) != nil {
			message = "INJECTED_FAULT receipt is missing fenced authority"
		}
	case injectedFailure(begin) != nil && begin.GetInjectedFault() == nil:
		message = "INJECTED_FAULT decision is missing its receipt"
	default:
		return nil
	}
	return newActivationError(ActivationErrorUnknownOutcome, message, begin.GetActivationId(), begin.GetAttempt(), nil)
}
