package agnt5

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// A yes to one plan isn't a yes to the next one.
func TestATryThatAsksSomethingElseGetsItsOwnAnswer(t *testing.T) {
	for name, resumesAs := range map[string]string{
		"starts over with the first question": "Charge?",
		"goes on with the second":             "Delete everything?",
		// The text can hold a time. The run goes on where it paused, which was
		// at the second question.
		"has another text each time": "Delete everything at 12:01?",
	} {
		t.Run(name, func(t *testing.T) {
			eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
				run := start("yes", "no", "later")
				dispatch, tries := 0, 0
				err := run.finish(t, func(ctx *Context) error {
					dispatch++
					first := true
					_, err := run.tried(ctx, func(ctx *Context) (string, error) {
						prompt := "Charge?"
						if dispatch == 3 {
							prompt = resumesAs
						}
						if !first {
							prompt = "Delete everything?"
						}
						first = false
						answer, err := run.ask(ctx, prompt)
						if err != nil {
							return "", err
						}
						tries++
						run.log = append(run.log, prompt+" "+answer)
						if answer == "yes" {
							return "", errTry
						}
						return answer, nil
					})
					if err != nil {
						return err
					}
					_, err = run.ask(ctx, "And now?")
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				run.wantAsked(t, "Charge?", "Delete everything?", "And now?")
				if want := []string{"0", "1", "2"}; !slices.Equal(run.numbers, want) {
					t.Fatalf("numbers = %q, want %q", run.numbers, want)
				}
				want := []string{"Charge? yes", "Charge? yes", "Delete everything? no"}
				if resumesAs != "Charge?" {
					want = []string{"Charge? yes", resumesAs + " no"}
				}
				run.want(t, want...)
			})
		})
	}
}

// Type and options are part of what is asked.
func TestATryThatOffersOtherOptionsAsksAgain(t *testing.T) {
	eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
		run := start("a", "a")
		var got []string
		err := run.finish(t, func(ctx *Context) error {
			first := true
			_, err := run.tried(ctx, func(ctx *Context) (string, error) {
				options := []HITLOption{{Label: "Refund", Value: "a"}}
				if !first {
					options[0].Label = "Delete"
				}
				answer, err := ctx.AskUser(UserInputRequest{Prompt: "Which?", Type: HITLSelect, Options: options})
				if err != nil {
					return "", err
				}
				got = append(got, options[0].Label+" "+answer)
				if first {
					first = false
					return "", errTry
				}
				return answer, nil
			})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		run.wantAsked(t, "Which?", "Which?")
		if got[len(got)-1] != "Delete a" {
			t.Fatalf("got %q", got)
		}
	})
}

// Outside a step that is tried again, a question is known by its place alone.
func TestAQuestionWithAnotherTextAfterAResumeKeepsItsAnswer(t *testing.T) {
	run := &triedRun{pausingRun: newPausingRun(), answers: []string{"yes"}}
	dispatch := 0
	err := run.finish(t, func(ctx *Context) error {
		dispatch++
		_, err := Step(ctx, "ask", func(ctx *Context) (string, error) {
			return run.ask(ctx, fmt.Sprintf("Go on at 12:0%d?", dispatch))
		})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	run.wantAsked(t, "Go on at 12:01?")
}

// Earlier versions asked a retried step's question again under the next number.
// A run that holds two answers can't tell a second question from a second try.
func TestARunThatAskedTwiceInAStepOnAnEarlierVersion(t *testing.T) {
	outer := activationID("project-1", "run-1", "", pb.ActivationKind_ACTIVATION_KIND_STEP, "step:outer:0")
	numbered := fmt.Sprintf(`{"0":"yes","q:0":%q,"q:1":%q}`, questionID(outer, 0), questionID(outer, 1))
	for name, test := range map[string]struct {
		events   string
		firstTry bool
	}{
		"0.14.1": {`{"0":"yes"}`, false}, "with numbers in each step": {numbered, false},
		"0.14.1, on the first try": {`{"0":"yes"}`, true}, "with numbers in each step, on the first try": {numbered, true},
	} {
		t.Run(name, func(t *testing.T) {
			run := &triedRun{pausingRun: newPausingRun()}
			run.metadata = map[string]string{
				"pause_reason": "user_input_required", "pause_index": "1", "user_response": "no", "question": "Charge?",
				"step_parent_correlation_id": outer, "workflow_correlation_id": "workflow-1", "step_events": test.events,
			}
			run.runtime.before("", "step:outer:0", pb.ActivationKind_ACTIVATION_KIND_STEP, pb.ActivationStatus_ACTIVATION_STATUS_RETRY_READY, "")
			if test.firstTry {
				run.runtime.attempts[outer] = 0
			}
			tries := 0
			err := run.finish(t, func(ctx *Context) error {
				_, err := run.tried(ctx, func(ctx *Context) (string, error) {
					for range 2 {
						answer, err := run.ask(ctx, "Charge?")
						if err != nil {
							return "", err
						}
						run.log = append(run.log, answer)
					}
					if tries++; tries == 1 {
						return "", errTry
					}
					return "", nil
				})
				return err
			})
			if test.firstTry {
				if err != nil {
					t.Fatal(err)
				}
				run.want(t, "yes", "no", "yes", "no")
				return
			}
			if !errors.Is(err, ErrNondeterministicReplay) || !strings.Contains(err.Error(), "earlier version") {
				t.Errorf("error = %v, want ErrNondeterministicReplay with what to do", err)
			}
			run.want(t)
		})
	}
}

// One answer is certain, whichever version saved it.
func TestARunThatAskedOnceInAStepOnAnEarlierVersionGoesOn(t *testing.T) {
	for name, keep := range map[string]string{"0.14.1": "", "with numbers in the step": questionKeyPrefix} {
		t.Run(name, func(t *testing.T) {
			run := &triedRun{pausingRun: newPausingRun(), answers: []string{"yes"}, earlier: func(metadata map[string]string) {
				metadata["step_events"] = keepEvents(t, metadata["step_events"], keep)
			}}
			tries := 0
			err := run.finish(t, func(ctx *Context) error {
				_, err := run.tried(ctx, func(ctx *Context) (string, error) {
					answer, err := run.ask(ctx, "Charge?")
					if err == nil {
						if tries++; tries == 1 {
							err = errTry
						}
					}
					return answer, err
				})
				return err
			})
			if err != nil || tries != 2 {
				t.Fatalf("%d tries, %v", tries, err)
			}
			run.wantAsked(t, "Charge?")
		})
	}
}

// A finished step inside keeps its result, so what its question depends on goes
// in its key. A key also tells the steps of goroutines apart.
func TestAnApprovalWithTheAmountInItsKeyIsAskedForEachAmount(t *testing.T) {
	for _, inGoroutine := range []bool{false, true} {
		t.Run(fmt.Sprintf("goroutine=%t", inGoroutine), func(t *testing.T) {
			eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
				run := start("yes", "no")
				amount := 10
				err := run.finish(t, func(ctx *Context) error {
					_, err := run.tried(ctx, func(ctx *Context) (answer string, err error) {
						confirm := func() {
							answer, err = StepWithKey(ctx, "confirm", fmt.Sprint(amount), func(ctx *Context) (string, error) {
								return run.ask(ctx, fmt.Sprintf("Charge %d?", amount))
							})
						}
						if inGoroutine {
							var group sync.WaitGroup
							group.Go(confirm)
							group.Wait()
						} else {
							confirm()
						}
						if err != nil || answer != "yes" {
							return answer, err
						}
						if amount == 10 {
							amount = 500
							return "", errTry
						}
						run.log = append(run.log, "charged")
						return "", nil
					})
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				run.wantAsked(t, "Charge 10?", "Charge 500?")
				run.want(t)
			})
		})
	}
}

// The first answer can be for the step's question in this try, or for one in a
// try that failed: 0.14.1 saved no more than the numbers.
func TestARunThatAskedInAStepAndThenInsideItOnAnEarlierVersionStops(t *testing.T) {
	run := &triedRun{pausingRun: newPausingRun(), answers: []string{"yes", "no"}, earlier: func(metadata map[string]string) {
		metadata["step_events"] = keepEvents(t, metadata["step_events"], "")
	}}
	err := run.finish(t, func(ctx *Context) error {
		_, err := run.tried(ctx, func(ctx *Context) (string, error) {
			if _, err := run.ask(ctx, "Start?"); err != nil {
				return "", err
			}
			return Step(ctx, "confirm", func(ctx *Context) (string, error) { return run.ask(ctx, "Charge?") })
		})
		return err
	})
	if !errors.Is(err, ErrNondeterministicReplay) || !strings.Contains(err.Error(), "earlier version") {
		t.Errorf("error = %v, want ErrNondeterministicReplay with what to do", err)
	}
	run.wantAsked(t, "Start?", "Charge?")
}

// keepEvents keeps the answers of a pause, and the entries that start with prefix.
func keepEvents(t *testing.T, events, prefix string) string {
	t.Helper()
	var all, kept = map[string]*string{}, map[string]*string{}
	if err := json.Unmarshal([]byte(events), &all); err != nil {
		t.Fatal(err)
	}
	for key, value := range all {
		if _, err := strconv.Atoi(key); err == nil || prefix != "" && strings.HasPrefix(key, prefix) {
			kept[key] = value
		}
	}
	payload, err := json.Marshal(kept)
	if err != nil {
		t.Fatal(err)
	}
	return string(payload)
}
