package agnt5

import (
	"errors"
	"strings"
	"testing"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

func recordedStepFailure(code, data string) *pb.BeginActivationResponse {
	receipt := &pb.ActivationUnknownOutcomeReceipt{ErrorCode: code}
	if data != "" {
		receipt.ErrorData = inlineActivationPayload([]byte(data))
	}
	return &pb.BeginActivationResponse{
		Outcome:        pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_UNKNOWN_OUTCOME,
		ActivationId:   activationID("project-1", "run-1", "", pb.ActivationKind_ACTIVATION_KIND_STEP, "step:charge:0"),
		UnknownOutcome: receipt,
	}
}

// A step that failed returns its recorded error when the run replays, so a
// workflow that reads the error takes the same branch.
func TestStepReplaysItsRecordedFailure(t *testing.T) {
	journal := newReplayJournal()
	calls := 0
	workflow := func() (string, error) {
		ctx := newActivationTestContext(&journal.recordingActivationWriter)
		ctx.activationWriter = journal
		_, err := Step(ctx, "charge", func(*Context) (string, error) {
			calls++
			return "", errors.New("card declined")
		})
		if err != nil && strings.Contains(err.Error(), "card declined") {
			return "ask for another card", err
		}
		return "give up", err
	}
	first, _ := workflow()
	second, err := workflow()
	if first != "ask for another card" || second != first || calls != 1 {
		t.Fatalf("first=%q second=%q calls=%d error=%v", first, second, calls, err)
	}
	var activationErr *ActivationError
	if !errors.As(err, &activationErr) || activationErr.Code != ActivationErrorUnknownOutcome || !errors.Is(err, ErrActivationUnknownOutcome) {
		t.Fatalf("replayed error = %#v, want an unknown outcome activation error", err)
	}
	if activationErr.Message != "step failed earlier: STEP_FAILED: card declined" {
		t.Fatalf("message = %q", activationErr.Message)
	}
	if cause := errors.Unwrap(err); cause == nil || cause.Error() != "card declined" {
		t.Fatalf("cause = %v, want the recorded message alone", cause)
	}
}

// A step write the runtime answers with the failure it already holds returns
// the same error a begin would.
func TestDecidedStepWriteReturnsTheRecordedFailure(t *testing.T) {
	_, _, err := admitStepDecision[string](
		newActivationTestContext(&recordingActivationWriter{}), "charge", "step:charge:0",
		recordedStepFailure("STEP_FAILED", `{"message":"card declined"}`),
		activationID("project-1", "run-1", "", pb.ActivationKind_ACTIVATION_KIND_STEP, "step:charge:0"),
	)
	if err == nil || !strings.HasSuffix(err.Error(), ": STEP_FAILED: card declined") {
		t.Fatalf("error = %v", err)
	}
}

// Without the step's own recorded error, nobody saw it fail, and the text
// stays as it was.
func TestStepWithNoRecordedErrorKeepsAnUnknownOutcome(t *testing.T) {
	for name, test := range map[string]struct{ code, data, want string }{
		"no code":         {"", "", "activation has an unknown external outcome"},
		"no data":         {"STEP_FAILED", "", "activation has an unknown external outcome: STEP_FAILED"},
		"no message":      {"STEP_FAILED", `{"type":"x"}`, "activation has an unknown external outcome: STEP_FAILED"},
		"unreadable data": {"STEP_FAILED", `{`, "activation has an unknown external outcome: STEP_FAILED"},
		"worker lost":     {"WORKER_LOST", `{"message":"lease expired"}`, "activation has an unknown external outcome: WORKER_LOST"},
	} {
		t.Run(name, func(t *testing.T) {
			writer := &recordingActivationWriter{beginResponse: recordedStepFailure(test.code, test.data)}
			_, err := Step(newActivationTestContext(writer), "charge", func(*Context) (string, error) {
				t.Fatal("the step ran")
				return "", nil
			})
			var activationErr *ActivationError
			if !errors.As(err, &activationErr) || activationErr.Code != ActivationErrorUnknownOutcome || activationErr.Message != test.want || activationErr.Cause != nil {
				t.Fatalf("error = %#v, want %q", err, test.want)
			}
		})
	}
}
