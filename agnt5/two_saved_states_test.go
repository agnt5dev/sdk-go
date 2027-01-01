package agnt5

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"testing"
	"time"
)

// After a timer the runtime sends what the sleep saved, and still what the last
// question saved before it. The sleep's is newer.

// eachRuntime also tests a runtime that still sends the last answer after a timer,
// so nothing in the dispatch says which of the two is newer.
func eachRuntime(t *testing.T, test func(t *testing.T, keepsAnswer bool)) {
	for _, keepsAnswer := range []bool{false, true} {
		t.Run(fmt.Sprintf("answer kept=%t", keepsAnswer), func(t *testing.T) { test(t, keepsAnswer) })
	}
}

// The second pause had finished when the third one began.
func TestAPauseAfterAQuestionStaysFinished(t *testing.T) {
	eachRuntime(t, func(t *testing.T, keepsAnswer bool) {
		for _, before := range []string{"a pause", "a step with a pause"} {
			run := &triedRun{pausingRun: newPausingRun(), answers: []string{"yes"}}
			run.keepsAnswer = keepsAnswer
			err := run.finish(t, func(ctx *Context) error {
				if before == "a pause" {
					if err := ctx.Sleep(time.Second); err != nil {
						return err
					}
				} else if _, err := Step(ctx, "first", func(ctx *Context) (string, error) { return "", ctx.Sleep(time.Second) }); err != nil {
					return err
				}
				if _, err := run.ask(ctx, "Go on?"); err != nil {
					return err
				}
				for _, pause := range []time.Duration{2 * time.Second, 3 * time.Second} {
					if err := ctx.Sleep(pause); err != nil {
						return err
					}
				}
				return run.step(ctx, "after")
			})
			if err != nil {
				t.Fatal(err)
			}
			run.wantAsked(t, "Go on?")
			run.want(t, "wait 1s", "wait 2s", "wait 3s", "after")
		}
	})
}

// Two tries failed, the second one after the last question. The third is for 5.
func TestAPauseKeepsTheModelCallsOfATryThatFailedAfterTheLastQuestion(t *testing.T) {
	eachRuntime(t, func(t *testing.T, keepsAnswer bool) {
		eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
			run, model, failures := start("yes", "yes", "yes"), &planner{}, 0
			run.keepsAnswer = keepsAnswer
			err := run.finish(t, func(ctx *Context) error {
				_, err := run.tried(ctx, func(ctx *Context) (string, error) {
					amount, err := generate(ctx, model, "Plan", "")
					if err != nil {
						return "", err
					}
					if failures == 2 {
						if err := ctx.Sleep(time.Second); err != nil {
							return "", err
						}
					}
					if _, err := run.ask(ctx, "Charge "+amount+"?"); err != nil {
						return "", err
					}
					if failures < 2 {
						failures++
						return "", errTry
					}
					run.log = append(run.log, "charged "+amount)
					return "", nil
				})
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			run.wantAsked(t, "Charge 10?", "Charge 1000?", "Charge 5?")
			run.want(t, "wait 1s", "charged 5")
			if model.calls != 3 {
				t.Errorf("the model was called %d times", model.calls)
			}
		})
	})
}

// The step inside failed again after the last question. The resumed run goes on
// in its third run, and doesn't get the failure of the second one once more.
func TestAPauseKeepsHowOftenAStepRanAgainAfterTheLastQuestion(t *testing.T) {
	eachRuntime(t, func(t *testing.T, keepsAnswer bool) {
		eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
			run, failures, tries := start("yes", "yes"), 0, 0
			run.keepsAnswer = keepsAnswer
			err := run.finish(t, func(ctx *Context) error {
				_, err := run.tried(ctx, func(ctx *Context) (string, error) {
					tries++
					return Step(ctx, "charge", func(ctx *Context) (string, error) {
						prompt := []string{"First?", "Second?", "Second?"}[failures]
						if _, err := run.ask(ctx, prompt); err != nil {
							return "", err
						}
						if failures < 2 {
							failures++
							return "", errTry
						}
						return "", ctx.Sleep(time.Second)
					})
				})
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			run.wantAsked(t, "First?", "Second?")
			run.want(t, "wait 1s")
			// One for each failure, and one after each of the three pauses.
			if tries != 6 {
				t.Errorf("the step's function ran %d times, want 6", tries)
			}
		})
	})
}

// Where the two differ, the last pause is right, whichever kind it was.
func TestTheLastPauseWinsOverTheOneBeforeIt(t *testing.T) {
	continuation, err := json.Marshal(map[string]any{
		"completed_steps": map[string]string{"sleep:0": "sleep", "sleep:1": "sleep"},
		"step_events":     map[string]string{"0": "yes", "a:step": "2", "n:step model:m": "1", "f:0": "true", "p:step": "4:2", "p:other": "1:1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	metadata := map[string]string{
		"completed_steps":  `{"sleep:0":"question","sleep:2":"question"}`,
		"step_events":      `{"a:step":"1","n:step model:m":"3","p:step":"2:1","p:other":"3:3"}`,
		"continuation_b64": base64.RawURLEncoding.EncodeToString(continuation),
	}
	for last, want := range map[string]string{"sleep": `"sleep"`, "question": `"question"`} {
		if last == "question" {
			metadata["user_response"], metadata["pause_index"] = "no", "1"
		}
		ctx := newActivationTestContext(nil)
		ctx.loadReplayMetadata(metadata)
		if got := string(ctx.shared.completedSteps["sleep:0"]); got != want {
			t.Errorf("after a %s, sleep:0 = %s, want %s", last, got, want)
		}
		if got := len(ctx.shared.completedSteps); got != 3 {
			t.Errorf("after a %s, the run has %d finished steps, want 3", last, got)
		}
		calls := ctx.shared.callsBefore[activationCounter{parentID: "step", namespace: "model:m"}]
		if again := ctx.shared.again["step"].times; again != 2 || calls != 3 || !ctx.shared.answersUsed[0] {
			t.Errorf("after a %s, the step ran again %d times and made %d calls, want 2 and 3", last, again, calls)
		}
		if step, other := ctx.shared.paused["step"], ctx.shared.paused["other"]; step != (pausedStep{4, 2}) || other != (pausedStep{3, 3}) {
			t.Errorf("after a %s, the steps paused at %v and %v, want the later attempt of each", last, step, other)
		}
		delete(metadata, "user_response")
	}
}

// A pause inside an inner step ended, the inner step failed, and the worker was
// lost. The next try asks something else before it gets back to that pause, so no
// pause has saved that it finished. The run only knows from the timer that the
// runtime still names after the answer.
func TestAPauseStaysFinishedWhenALostWorkersNextTryAsksFirst(t *testing.T) {
	eachRuntime(t, func(t *testing.T, keepsAnswer bool) {
		eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
			run, failed, lost := start("yes", "yes"), false, false
			run.keepsAnswer = keepsAnswer
			err := run.finish(t, func(ctx *Context) error {
				_, err := run.tried(ctx, func(ctx *Context) (string, error) {
					if failed && !lost {
						lost = true
						panic(workerCrash{})
					}
					question := "First?"
					if failed {
						question = "Second?"
					}
					if _, err := run.ask(ctx, question); err != nil {
						return "", err
					}
					return Step(ctx, "inner", func(ctx *Context) (string, error) {
						if err := ctx.Sleep(time.Second); err != nil {
							return "", err
						}
						if !failed {
							failed = true
							return "", errTry
						}
						return "", nil
					})
				})
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			run.wantAsked(t, "First?", "Second?")
			run.want(t, "wait 1s")
			if !lost {
				t.Error("no worker was lost")
			}
		})
	})
}
