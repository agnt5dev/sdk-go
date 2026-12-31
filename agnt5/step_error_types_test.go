package agnt5

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

var errRateLimited = errors.New("rate limited")

type gatewayError struct {
	StatusCode int
	APIKey     string
	Header     http.Header
}

func (e *gatewayError) Error() string { return fmt.Sprintf("status %d", e.StatusCode) }

// A loop that tries again only after some errors takes the same way when the
// run is replayed. It used to get an error with no type, stop, and end the run.
func TestReplayedRetryLoopStillKnowsItsError(t *testing.T) {
	for _, test := range []struct {
		name  string
		err   error
		retry func(error) bool
	}{
		{"a wrapped sentinel", fmt.Errorf("charge: %w", errRateLimited), func(err error) bool { return errors.Is(err, errRateLimited) }},
		{"a timeout", fmt.Errorf("charge: %w", context.DeadlineExceeded), func(err error) bool { return errors.Is(err, context.DeadlineExceeded) }},
		{"a typed error", &gatewayError{StatusCode: 429}, func(err error) bool {
			var gateway *gatewayError
			return errors.As(err, &gateway) && gateway.StatusCode == 429
		}},
		{"an SDK error", newActivationError(ActivationErrorCancelled, "cancelled", "", 0, nil), func(err error) bool {
			return errors.Is(err, ErrActivationCancelled)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			journal := newReplayJournal()
			calls, refunds := 0, 0
			workflow := func() (string, error) {
				ctx := newActivationTestContext(&journal.recordingActivationWriter)
				ctx.activationWriter = journal
				for {
					charged, err := Step(ctx, "charge", func(*Context) (string, error) {
						if calls++; calls == 1 {
							return "", test.err
						}
						return "charged", nil
					})
					if err == nil {
						return charged, nil
					}
					if !test.retry(err) {
						refunds++
						return "", err
					}
				}
			}
			for range 3 {
				if charged, err := workflow(); err != nil || charged != "charged" {
					t.Fatalf("got %q and %v, want the charge", charged, err)
				}
			}
			if calls != 2 || refunds != 0 {
				t.Fatalf("%d calls and %d refunds, want 2 and none", calls, refunds)
			}
		})
	}
}

func replayedStepError(t *testing.T, failure error) (error, *pb.FailActivationRequest) {
	t.Helper()
	journal := newReplayJournal()
	var err error
	for range 2 {
		ctx := newActivationTestContext(&journal.recordingActivationWriter)
		ctx.activationWriter = journal
		_, err = Step(ctx, "charge", func(*Context) (string, error) { return "", failure })
	}
	if len(journal.failures) != 1 {
		t.Fatalf("%d failures recorded, want 1", len(journal.failures))
	}
	for _, request := range journal.failures {
		return err, request
	}
	return nil, nil
}

func TestRecordedStepFailureHoldsNoCredentials(t *testing.T) {
	const leak = "sk-leaked"
	failure := &gatewayError{StatusCode: 429, APIKey: leak, Header: http.Header{"Authorization": {"Bearer " + leak}}}
	err, request := replayedStepError(t, fmt.Errorf("charge: %w", failure))
	if strings.Contains(string(request.GetErrorData().GetInlineData()), leak) {
		t.Fatalf("the record holds a credential: %s", request.GetErrorData().GetInlineData())
	}
	var data map[string]any
	if json.Unmarshal(request.GetErrorData().GetInlineData(), &data) != nil || data["message"] != "charge: status 429" || data["type"] != "*fmt.wrapError" {
		t.Fatalf("record = %v, want the message and type that other readers use", data)
	}
	var gateway *gatewayError
	if !errors.As(err, &gateway) || gateway.StatusCode != 429 || gateway.APIKey != "" || gateway.Header != nil {
		t.Fatalf("restored %#v", gateway)
	}
}

// Earlier versions recorded a pause inside a step as the step's failure. An
// error that pauses a run is an instruction: made again from such a record, it
// would pause the run a second time with nothing to wait for.
func TestReplayedStepErrorNeverPausesTheRun(t *testing.T) {
	for _, pause := range []error{&WaitingForUserInputError{}, &durableSleepSuspensionError{}} {
		journal := newReplayJournal()
		charge := func() error {
			ctx := newActivationTestContext(&journal.recordingActivationWriter)
			ctx.activationWriter = journal
			_, err := Step(ctx, "charge", func(*Context) (string, error) { return "", errors.New("declined") })
			return err
		}
		_ = charge()
		for _, recorded := range journal.failures {
			recorded.ErrorData = stepFailureRequest(&Context{}, fmt.Errorf("charge: %w", pause), false, time.Now()).GetErrorData()
		}
		err := charge()
		if !errors.Is(err, ErrActivationUnknownOutcome) || len(journal.failures) != 1 {
			t.Fatalf("error = %v, want the recorded failure", err)
		}
		var suspension *durableSleepSuspensionError
		if IsWaitingForUserInput(err) || errors.As(err, &suspension) {
			t.Fatalf("a replayed %T still pauses", pause)
		}
	}
}

// A field can hold a whole document, and the runtime refuses a large record.
func TestRecordedStepFailureStaysSmall(t *testing.T) {
	joined := make([]error, 200)
	for i := range joined {
		joined[i] = &longError{A: strings.Repeat("a", 5000), B: strings.Repeat("b", 5000), C: strings.Repeat("c", 5000), D: strings.Repeat("d", 5000)}
	}
	_, request := replayedStepError(t, fmt.Errorf("charge: %w", hidden{errors.Join(joined...)}))
	if size := len(request.GetErrorData().GetInlineData()); size > 64<<10 {
		t.Fatalf("the record is %d bytes", size)
	}
}

type longError struct{ A, B, C, D string }

func (*longError) Error() string { return "long" }

type hidden struct{ err error }

func (hidden) Error() string   { return "hidden" }
func (h hidden) Unwrap() error { return h.err }
