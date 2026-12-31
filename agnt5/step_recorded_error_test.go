package agnt5

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// replayFailedStep runs a step whose earlier outcome the runtime answers with
// receipt, and returns the step's error.
func replayFailedStep(t *testing.T, receipt *pb.ActivationUnknownOutcomeReceipt) error {
	t.Helper()
	writer := &recordingActivationWriter{}
	writer.beginResponse = &pb.BeginActivationResponse{
		Outcome:        pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_UNKNOWN_OUTCOME,
		ActivationId:   activationID("project-1", "run-1", "", pb.ActivationKind_ACTIVATION_KIND_STEP, "step:charge:0"),
		Attempt:        1,
		UnknownOutcome: receipt,
	}
	_, err := Step(newActivationTestContext(writer), "charge", func(*Context) (string, error) {
		t.Error("a failed step's function ran again")
		return "", nil
	})
	if !errors.Is(err, ErrActivationUnknownOutcome) {
		t.Fatalf("error = %v, want it to match ErrActivationUnknownOutcome", err)
	}
	var activationErr *ActivationError
	if !errors.As(err, &activationErr) || activationErr.Code != ActivationErrorUnknownOutcome {
		t.Fatalf("error = %#v, want an ActivationError with its code", err)
	}
	return err
}

func recordedErrorData(t *testing.T, data any) *pb.ActivationPayload {
	t.Helper()
	encoded, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	return inlineActivationPayload(encoded)
}

func TestReplayedStepFailureHasTheRecordedMessageAndCode(t *testing.T) {
	// The record is the one a failing step writes itself.
	recorded := stepFailureRequest(&Context{}, errors.New("card declined"), false, time.Now())
	err := replayFailedStep(t, &pb.ActivationUnknownOutcomeReceipt{
		ErrorCode: recorded.GetErrorCode(),
		ErrorData: recorded.GetErrorData(),
	})
	if !strings.HasSuffix(err.Error(), ": STEP_FAILED: card declined") {
		t.Fatalf("error = %q, want the recorded code and message", err)
	}
	// The recorded error alone, for code that compares its text.
	if cause := errors.Unwrap(err); cause == nil || cause.Error() != "card declined" {
		t.Fatalf("cause = %v, want the recorded error", cause)
	}
}

func TestReplayedStepFailureWithNoRecordedMessageKeepsItsText(t *testing.T) {
	const unknown = "activation has an unknown external outcome"
	for name, test := range map[string]struct {
		receipt *pb.ActivationUnknownOutcomeReceipt
		want    string
	}{
		"no receipt": {nil, unknown},
		"no data":    {&pb.ActivationUnknownOutcomeReceipt{ErrorCode: "STEP_FAILED"}, unknown + ": STEP_FAILED"},
		"no message": {&pb.ActivationUnknownOutcomeReceipt{
			ErrorCode: "STEP_FAILED", ErrorData: recordedErrorData(t, map[string]string{"type": "x"}),
		}, unknown + ": STEP_FAILED"},
		"data that isn't an object": {&pb.ActivationUnknownOutcomeReceipt{
			ErrorCode: "STEP_FAILED", ErrorData: recordedErrorData(t, "text"),
		}, unknown + ": STEP_FAILED"},
		// Nobody saw this step fail, so what the record says isn't its error.
		"a worker lost mid-step": {&pb.ActivationUnknownOutcomeReceipt{
			ErrorCode: "WORKER_LOST", ErrorData: recordedErrorData(t, map[string]string{"message": "lease expired"}),
		}, unknown + ": WORKER_LOST"},
	} {
		t.Run(name, func(t *testing.T) {
			err := replayFailedStep(t, test.receipt)
			if !strings.HasSuffix(err.Error(), ": "+test.want) || errors.Unwrap(err) != nil {
				t.Fatalf("error = %q with cause %v, want %q with none", err, errors.Unwrap(err), test.want)
			}
		})
	}
}

// A run that reads its own failed step again takes the branch it took first.
// The record is the one the step wrote, not one made for the test.
func TestWorkflowTakesTheSameBranchWhenItsFailedStepReplays(t *testing.T) {
	journal := newReplayJournal()
	calls := 0
	workflow := func() string {
		ctx := newActivationTestContext(&journal.recordingActivationWriter)
		ctx.activationWriter = journal
		_, err := Step(ctx, "charge", func(*Context) (string, error) {
			calls++
			return "", errors.New("card declined")
		})
		if err != nil && strings.Contains(err.Error(), "card declined") {
			return "ask for another card"
		}
		return "give up"
	}
	first, second := workflow(), workflow()
	if first != "ask for another card" || second != first {
		t.Fatalf("branches = %q then %q, want the same one", first, second)
	}
	if calls != 1 {
		t.Fatalf("the step ran %d times, want once", calls)
	}
}

// A step write the runtime answers with the failure it already holds gives the
// same error a begin does.
func TestDecidedStepWriteHasTheRecordedMessage(t *testing.T) {
	id := activationID("project-1", "run-1", "", pb.ActivationKind_ACTIVATION_KIND_STEP, "step:charge:0")
	_, _, err := admitStepDecision[string](
		newActivationTestContext(&recordingActivationWriter{}), "charge", "step:charge:0",
		&pb.BeginActivationResponse{
			Outcome:      pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_UNKNOWN_OUTCOME,
			ActivationId: id,
			UnknownOutcome: &pb.ActivationUnknownOutcomeReceipt{
				ErrorCode: stepFailedCode, ErrorData: recordedErrorData(t, map[string]string{"message": "card declined"}),
			},
		}, id,
	)
	if err == nil || !strings.HasSuffix(err.Error(), ": STEP_FAILED: card declined") {
		t.Fatalf("error = %v, want the recorded code and message", err)
	}
}
