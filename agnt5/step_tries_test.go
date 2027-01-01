package agnt5

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// triedRun drives a run whose step is tried again, and answers its questions in
// the order given.
type triedRun struct {
	*pausingRun
	answers []string
	asked   []string
	numbers []string
	declare bool
	// config is that of the step, when it isn't the usual one.
	config StepConfig
	// earlier takes out of a pause what earlier versions don't save in it.
	earlier func(map[string]string)
}

// tried is the step under test. Unless config says otherwise, it has nine tries: after a crash, each recorded
// failure on the way to the one that is run again uses one up.
func (r *triedRun) tried(ctx *Context, fn func(*Context) (string, error)) (string, error) {
	config := r.config
	if config.MaxAttempts == 0 {
		config = StepConfig{MaxAttempts: 9}
	}
	if r.declare {
		step, err := NewStep("outer", func(ctx *Context, _ string) (string, error) { return fn(ctx) }, config)
		if err != nil {
			return "", err
		}
		return step.Execute(ctx, "", "k")
	}
	if ctx.shared.registry == nil {
		worker := NewWorker("tries-test")
		if err := RegisterFunction(worker, "outer", func(*Context, int) (int, error) { return 0, nil }, WithRetry(config.MaxAttempts, int(config.InitialInterval.Milliseconds()), int(config.MaxInterval.Milliseconds())), WithBackoff("exponential", max(config.Multiplier, 1))); err != nil {
			return "", err
		}
		ctx.shared.registry = worker.registry
	}
	return Step(ctx, "outer", fn)
}

func (r *triedRun) ask(ctx *Context, prompt string) (string, error) {
	return ctx.AskUser(UserInputRequest{Prompt: prompt})
}

// did is a step inside the one under test that notes that it ran.
func (r *triedRun) did(ctx *Context, name string, err error) error {
	_, err = Step(ctx, name, func(*Context) (string, error) { r.log = append(r.log, name); return name, err })
	return err
}

func (r *triedRun) finish(t *testing.T, workflow func(*Context) error) error {
	t.Helper()
	for range 30 {
		paused, err := r.dispatch(t, workflow)
		var waiting *WaitingForUserInputError
		if errors.As(err, &waiting) {
			if len(r.asked) == len(r.answers) {
				t.Fatalf("the run asked %q after %q", waiting.Request.Prompt, r.asked)
			}
			r.metadata = maps.Clone(waiting.pause)
			r.metadata["user_response"] = r.answers[len(r.asked)]
			r.asked, r.numbers = append(r.asked, waiting.Request.Prompt), append(r.numbers, waiting.pause["pause_index"])
			if r.earlier != nil {
				r.earlier(r.metadata)
			}
		} else if !paused {
			return err
		} else if continuation, ok := decodeDurableContinuation(r.metadata); ok && r.earlier != nil && continuation.StepEvents != nil {
			saved := map[string]string{"step_events": string(continuation.StepEvents)}
			r.earlier(saved)
			continuation.StepEvents = json.RawMessage(saved["step_events"])
			payload, _ := json.Marshal(continuation)
			r.metadata["continuation_b64"] = base64.RawURLEncoding.EncodeToString(payload)
		}
	}
	t.Fatalf("the run never ended: %v", r.log)
	return nil
}

func (r *triedRun) wantAsked(t *testing.T, prompts ...string) {
	t.Helper()
	if !slices.Equal(r.asked, prompts) {
		t.Fatalf("the run asked %q, want %q", r.asked, prompts)
	}
}

// eachTriedRun runs a test for both kinds of step with retries, and for steps
// recorded with two calls and with one.
func eachTriedRun(t *testing.T, test func(*testing.T, func(answers ...string) *triedRun)) {
	for _, declare := range []bool{true, false} {
		for _, writes := range []bool{true, false} {
			t.Run(fmt.Sprintf("declared=%t/one write=%t", declare, writes), func(t *testing.T) {
				test(t, func(answers ...string) *triedRun {
					run := &triedRun{pausingRun: newPausingRun(), answers: answers, declare: declare}
					run.writes = writes
					return run
				})
			})
		}
	}
}

var errTry = errors.New("card network down")

// Each try asked again. A resumed run starts the step from the top, where it
// read the first answer, so a later no was never read and the card was charged.
func TestAQuestionOfAStepThatIsTriedAgainIsAskedOnce(t *testing.T) {
	charge := func(run *triedRun, asking func(*Context) (string, error)) func(*Context) error {
		tries := 0
		return func(ctx *Context) error {
			_, err := run.tried(ctx, func(ctx *Context) (string, error) {
				answer, err := asking(ctx)
				if err != nil {
					return "", err
				}
				if answer != "yes" {
					return "declined", nil
				}
				if tries++; tries < 3 {
					return "", errTry
				}
				run.log = append(run.log, "charged")
				return "charged", nil
			})
			return err
		}
	}
	for name, asking := range map[string]func(*triedRun) func(*Context) (string, error){
		"in the step": func(run *triedRun) func(*Context) (string, error) {
			return func(ctx *Context) (string, error) { return run.ask(ctx, "Charge?") }
		},
		"in a step inside it": func(run *triedRun) func(*Context) (string, error) {
			return func(ctx *Context) (string, error) {
				return Step(ctx, "confirm", func(ctx *Context) (string, error) { return run.ask(ctx, "Charge?") })
			}
		},
		"two steps further inside": func(run *triedRun) func(*Context) (string, error) {
			return func(ctx *Context) (string, error) {
				return Step(ctx, "check", func(ctx *Context) (string, error) {
					return Step(ctx, "confirm", func(ctx *Context) (string, error) { return run.ask(ctx, "Charge?") })
				})
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
				run := start("yes", "no", "no")
				if err := run.finish(t, charge(run, asking(run))); err != nil {
					t.Fatal(err)
				}
				run.wantAsked(t, "Charge?")
				run.want(t, "charged")
			})
		})
	}
}

// The same steps run whether or not the worker is lost between two tries.
func TestATryKeepsWhatFinishedInsideTheStep(t *testing.T) {
	for _, crash := range []bool{false, true} {
		t.Run(fmt.Sprintf("crash=%t", crash), func(t *testing.T) {
			eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
				run := start()
				failures := 2
				err := run.finish(t, func(ctx *Context) error {
					tries := 0
					_, err := run.tried(ctx, func(ctx *Context) (string, error) {
						if tries++; crash && tries == 2 {
							panic(workerCrash{})
						}
						if err := run.did(ctx, "reserve", nil); err != nil {
							return "", err
						}
						if err := run.did(ctx, "reserve", nil); err != nil {
							return "", err
						}
						if err := ctx.Sleep(time.Second); err != nil {
							return "", err
						}
						if failures--; failures >= 0 {
							return "", errTry
						}
						return "", run.did(ctx, "charge", nil)
					})
					if err != nil {
						return err
					}
					return run.did(ctx, "reserve", nil)
				})
				if err != nil {
					t.Fatal(err)
				}
				run.want(t, "reserve", "reserve", "wait 1s", "charge", "reserve")
			})
		})
	}
}

// A step that failed is run again, with what finished inside it kept.
func TestATryRunsAFailedStepInsideAgain(t *testing.T) {
	for _, when := range []string{"at once", "after a pause", "after a crash"} {
		t.Run(when, func(t *testing.T) {
			eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
				run := start()
				failed, crashed := 0, false
				err := run.finish(t, func(ctx *Context) error {
					_, err := run.tried(ctx, func(ctx *Context) (string, error) {
						if failed == 2 && !crashed && when == "after a crash" {
							crashed = true
							panic(workerCrash{})
						}
						if err := run.did(ctx, "first", nil); err != nil {
							return "", err
						}
						return Step(ctx, "middle", func(ctx *Context) (string, error) {
							if err := run.did(ctx, "inside", nil); err != nil {
								return "", err
							}
							if failed == 2 && when == "after a pause" {
								if err := ctx.Sleep(time.Second); err != nil {
									return "", err
								}
							}
							return Step(ctx, "last", func(*Context) (string, error) {
								if failed < 2 {
									failed++
									return "", errTry
								}
								run.log = append(run.log, "last")
								return "last", nil
							})
						})
					})
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				if when == "after a pause" {
					run.want(t, "first", "inside", "wait 1s", "last")
				} else {
					run.want(t, "first", "inside", "last")
				}
			})
		})
	}
}

// A step that finished on a later try than its first is found after a crash.
func TestAStepThatFinishedOnALaterTryIsNotRunAgainAfterACrash(t *testing.T) {
	eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
		run := start()
		failed, crashed := false, false
		attempts := 0
		err := run.finish(t, func(ctx *Context) error {
			_, err := run.tried(ctx, func(ctx *Context) (string, error) {
				attempts++
				if err := run.did(ctx, "reserve", map[bool]error{false: errTry}[failed]); err != nil {
					failed = true
					return "", err
				}
				if !crashed {
					crashed = true
					panic(workerCrash{})
				}
				return "", run.did(ctx, "charge", nil)
			})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		run.want(t, "reserve", "reserve", "charge")
		if attempts != 3 {
			t.Fatalf("the crash used up another try: %d", attempts)
		}
	})
}

// However many tries a step takes.
func TestAStepThatFinishedOnAVeryLateTryIsNotRunAgainAfterACrash(t *testing.T) {
	run := &triedRun{pausingRun: newPausingRun()}
	const failures = 33
	tries := 0
	outer, err := NewStep("outer", func(ctx *Context, _ string) (string, error) {
		tries++
		if tries <= failures {
			return "", run.did(ctx, "reserve", errTry)
		}
		if err := run.did(ctx, "reserve", nil); err != nil {
			return "", err
		}
		if tries == failures+1 {
			panic(workerCrash{})
		}
		return "done", nil
	}, StepConfig{MaxAttempts: failures + 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := run.finish(t, func(ctx *Context) error { _, err := outer.Execute(ctx, "", "k"); return err }); err != nil {
		t.Fatal(err)
	}
	if len(run.log) != failures+1 || tries != failures+2 {
		t.Fatalf("the inner step ran %d times in %d tries", len(run.log), tries)
	}
}

// The step around it has tries of its own, and is itself run again. So the inner
// step can fail more often than any one step was tried.
func TestAStepThatFinishedInALaterRunOfTheStepAroundItIsNotRunAgainAfterACrash(t *testing.T) {
	for _, writes := range []bool{true, false} {
		t.Run(fmt.Sprintf("one write=%t", writes), func(t *testing.T) {
			run := &triedRun{pausingRun: newPausingRun()}
			run.writes = writes
			const failures = 5
			reserved, crashed := 0, false
			worker := NewWorker("tries-test")
			for name, tries := range map[string]int{"outer": 4, "middle": 3} {
				if err := RegisterFunction(worker, name, func(*Context, int) (int, error) { return 0, nil }, WithRetry(tries, 0, 0), WithBackoff("constant", 1)); err != nil {
					t.Fatal(err)
				}
			}
			middle := func(ctx *Context) (string, error) {
				_, err := Step(ctx, "reserve", func(*Context) (string, error) {
					run.log = append(run.log, "reserve")
					if reserved++; reserved <= failures {
						return "", errTry
					}
					return "", nil
				})
				if err == nil && !crashed {
					crashed = true
					panic(workerCrash{})
				}
				return "", err
			}
			err := run.finish(t, func(ctx *Context) error {
				ctx.shared.registry = worker.registry
				_, err := Step(ctx, "outer", func(ctx *Context) (string, error) { return Step(ctx, "middle", middle) })
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(run.log) != failures+1 {
				t.Fatalf("the inner step ran %d times", len(run.log))
			}
		})
	}
}

// The step went on from a failure. Running it again could succeed, and the step
// would then do the same thing in two ways.
func TestATryKeepsAFailureTheStepWentOnFrom(t *testing.T) {
	for _, crash := range []bool{false, true} {
		t.Run(fmt.Sprintf("crash=%t", crash), func(t *testing.T) {
			eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
				run := start()
				down, tries := true, 0
				err := run.finish(t, func(ctx *Context) error {
					_, err := run.tried(ctx, func(ctx *Context) (string, error) {
						var refused error
						if down {
							refused = errTry
						}
						if err := run.did(ctx, "card", refused); err != nil {
							if !errors.Is(err, errTry) {
								return "", err
							}
							if err := run.did(ctx, "bank", nil); err != nil {
								return "", err
							}
						}
						down = false
						if tries++; tries < 3 {
							if crash {
								panic(workerCrash{})
							}
							// The same error as the card's, which the step went on from.
							return "", run.did(ctx, "receipt", errTry)
						}
						return "", run.did(ctx, "receipt", nil)
					})
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				if crash {
					run.want(t, "card", "bank", "receipt")
				} else {
					run.want(t, "card", "bank", "receipt", "receipt", "receipt")
				}
			})
		})
	}
}

// Nothing says which of two calls made at the same time comes first, so a later
// try can't tell whose result is whose. A key does, and a step that has one can
// have tries of its own.
func TestStepsCalledFromGoroutinesAreRunAgain(t *testing.T) {
	eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
		run := start()
		try := 0
		_, err := run.dispatch(t, func(ctx *Context) error {
			_, err := run.tried(ctx, func(ctx *Context) (string, error) {
				try++
				// The branches come in another order in the second try.
				branches := []string{"a", "b"}
				if try == 2 {
					slices.Reverse(branches)
				}
				for _, branch := range branches {
					var group sync.WaitGroup
					group.Go(func() {
						got, err := Step(ctx, "fetch", func(*Context) (string, error) { return branch, nil })
						if err != nil || got != branch {
							t.Errorf("branch %s got %q, %v", branch, got, err)
						}
						if err := run.did(ctx, "save "+branch, nil); err != nil {
							t.Error(err)
						}
						failed := false
						keyed, err := NewStep("send", func(*Context, string) (string, error) {
							if !failed {
								failed = true
								return "", errTry
							}
							run.log = append(run.log, "send "+branch)
							return "", nil
						}, StepConfig{MaxAttempts: 2})
						if err != nil {
							t.Error(err)
							return
						}
						if _, err := keyed.Execute(ctx, "", branch); err != nil {
							t.Error(err)
						}
					})
					group.Wait()
				}
				if try == 1 {
					return "", errTry
				}
				return "", nil
			})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		run.want(t, "save a", "send a", "save b", "send b", "save b", "save a")
	})
}

// A branch that fails before its step leaves no call behind. In the next try it
// can come first, and must not get what another branch did.
func TestABranchDoesntGetAnothersStepInALaterTry(t *testing.T) {
	eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
		run := start()
		var mu sync.Mutex
		uploaded, got, try := map[string]int{}, map[string]string{}, 0
		_, err := run.dispatch(t, func(ctx *Context) error {
			_, err := run.tried(ctx, func(ctx *Context) (string, error) {
				try++
				var group sync.WaitGroup
				var failed error
				first := make(chan struct{})
				for _, file := range []string{"a", "b"} {
					group.Go(func() {
						if file == "b" {
							defer close(first)
							if try == 1 {
								failed = errTry
								return
							}
						} else {
							<-first
						}
						url, err := Step(ctx, "upload", func(*Context) (string, error) {
							mu.Lock()
							defer mu.Unlock()
							uploaded[file]++
							return "url of " + file, nil
						})
						mu.Lock()
						defer mu.Unlock()
						if got[file] = url; err != nil {
							t.Error(err)
						}
					})
				}
				group.Wait()
				return "", failed
			})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if uploaded["a"] == 0 || uploaded["b"] == 0 || got["a"] != "url of a" || got["b"] != "url of b" {
			t.Fatalf("uploads %v, results %v", uploaded, got)
		}
	})
}

// A step that a goroutine calls gets a new number in the next try, so the number
// that failed isn't run again, also when the run is resumed. The card was
// charged twice.
func TestAStepOfAGoroutineThatFinishedIsntRunAgainAfterAPause(t *testing.T) {
	for _, pause := range []string{"question", "sleep", "crash"} {
		t.Run(pause, func(t *testing.T) {
			eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
				run := start("yes")
				tries, crashed := 0, false
				err := run.finish(t, func(ctx *Context) error {
					_, err := run.tried(ctx, func(ctx *Context) (string, error) {
						tries++
						var refused error
						if tries == 1 {
							refused = errTry
						}
						card := make(chan error)
						go func() { card <- run.did(ctx, "card", refused) }()
						if err := <-card; errors.Is(err, errTry) {
							if err := run.did(ctx, "bank", nil); err != nil {
								return "", err
							}
						} else if err != nil {
							return "", err
						}
						if tries == 1 {
							return "", errors.New("no receipt")
						}
						switch pause {
						case "question":
							return run.ask(ctx, "Send?")
						case "sleep":
							return "", ctx.Sleep(time.Second)
						}
						if !crashed {
							crashed = true
							panic(workerCrash{})
						}
						return "", nil
					})
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				// The first card is the one that was refused.
				want := []string{"card", "bank", "card"}
				if pause == "sleep" {
					want = append(want, "wait 1s")
				}
				run.want(t, want...)
			})
		})
	}
}

// The same for a branch beside the step's own function, and for one that runs an
// agent whose tool has the step inside it.
func TestAGoroutineDoesntGetAStepOfTheFunctionItself(t *testing.T) {
	for _, inAgent := range []bool{false, true} {
		t.Run(fmt.Sprintf("agent=%t", inAgent), func(t *testing.T) {
			eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
				run := start()
				try := 0
				did := map[string]int{}
				_, err := run.dispatch(t, func(ctx *Context) error {
					_, err := run.tried(ctx, func(ctx *Context) (string, error) {
						save := func(ctx *Context, who string) (string, error) {
							return Step(ctx, "save", func(*Context) (string, error) { did[who]++; return who, nil })
						}
						if try++; try == 1 {
							for _, who := range []string{"first", "second"} {
								if got, err := save(ctx, who); err != nil || got != who {
									t.Errorf("%s got %q, %v", who, got, err)
								}
							}
							return "", errTry
						}
						if got, err := save(ctx, "first"); err != nil || got != "first" {
							t.Errorf("first got %q, %v", got, err)
						}
						done := make(chan error)
						go func() {
							if !inAgent {
								got, err := save(ctx, "beside")
								if err == nil && got != "beside" {
									err = fmt.Errorf("it got the result of %s", got)
								}
								done <- err
								return
							}
							tool, err := NewTool("save", func(ctx context.Context, _ map[string]any) (any, error) {
								return save(ctx.(*Context), "beside")
							}, WithoutDurableToolActivation())
							if err != nil {
								done <- err
								return
							}
							result, err := pausingAgent(t, tool, nil).Run(ctx, AgentInput{Message: "go"})
							if err == nil && result.Response != "got beside" {
								err = fmt.Errorf("the agent %s", result.Response)
							}
							done <- err
						}()
						return "", <-done
					})
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				if did["first"] != 1 || did["beside"] != 1 {
					t.Fatalf("saved %v", did)
				}
			})
		})
	}
}

// An earlier version recorded the failure of a step that the function went on
// from. Running that step again could succeed, so that the fallback's result
// would go to a later step of its name.
func TestATryKeepsAFailureFromAnEarlierVersion(t *testing.T) {
	run := &triedRun{pausingRun: newPausingRun()}
	const kind = pb.ActivationKind_ACTIVATION_KIND_STEP
	outer := run.runtime.before("", "step:outer:0", kind, pb.ActivationStatus_ACTIVATION_STATUS_RETRY_READY, "")
	card := run.runtime.before(outer, "step:card:0", kind, pb.ActivationStatus_ACTIVATION_STATUS_FAILED, "")
	run.runtime.failures[card] = &pb.FailActivationRequest{ErrorCode: stepFailedCode, ErrorData: inlineActivationPayload([]byte(`{"message":"card down"}`))}
	run.runtime.before(outer, "step:bank:0", kind, pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED, `"for the card"`)
	tries := 0
	err := run.finish(t, func(ctx *Context) error {
		_, err := run.tried(ctx, func(ctx *Context) (string, error) {
			if err := run.did(ctx, "card", nil); err != nil {
				if err := run.did(ctx, "bank", nil); err != nil {
					return "", err
				}
			}
			if tries++; tries == 1 {
				return "", errTry
			}
			got, err := Step(ctx, "bank", func(*Context) (string, error) { run.log = append(run.log, "bank"); return "for the fee", nil })
			if err == nil && got != "for the fee" {
				err = fmt.Errorf("the fee got the result %q", got)
			}
			return "", err
		})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	run.want(t, "bank")
}

// A try that ran out of time can leave a step running. The next try can't wait
// for it, and must not run it under the same record.
func TestATryDoesntShareAStepWithOneThatStillRuns(t *testing.T) {
	ctx := declaredContext(newDeclaredJournal(), "run-1")
	release, ended := make(chan struct{}), make(chan error, 1)
	tries := 0
	step, err := NewStep("outer", func(ctx *Context, _ string) (string, error) {
		tries++
		if tries == 1 {
			started := make(chan struct{})
			go func() {
				_, err := Step(ctx, "slow", func(*Context) (string, error) { close(started); <-release; return "", nil })
				ended <- err
			}()
			<-started
			return "", errTry
		}
		return Step(ctx, "slow", func(*Context) (string, error) { return "second", nil })
	}, StepConfig{MaxAttempts: 2})
	if err != nil {
		t.Fatal(err)
	}
	got, err := step.Execute(ctx, "", "k")
	close(release)
	if err != nil || got != "second" {
		t.Fatalf("got %q, %v", got, err)
	}
	<-ended
}

// A caller's key names one step in the whole run, so its failure is final.
func TestAFailedStepWithAKeyIsNotRunAgain(t *testing.T) {
	eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
		run := start()
		ran := 0
		_, err := run.dispatch(t, func(ctx *Context) error {
			_, err := run.tried(ctx, func(ctx *Context) (string, error) {
				return StepWithKey(ctx, "inner", "k", func(*Context) (string, error) { ran++; return "", errTry })
			})
			return err
		})
		if ran != 1 || !errors.Is(err, ErrActivationUnknownOutcome) || !errors.Is(err, errTry) {
			t.Fatalf("ran %d times: %v", ran, err)
		}
	})
}

// Without durable steps, the runtime knows a step by its key alone, and steps
// inside others are numbered together with the rest of the run's.
func TestATryKeepsWhatFinishedWithoutDurableSteps(t *testing.T) {
	for _, crash := range []bool{false, true} {
		t.Run(fmt.Sprintf("crash=%t", crash), func(t *testing.T) {
			writer := &memoizingCheckpointWriter{outputs: map[string][]byte{}}
			run := &triedRun{pausingRun: newPausingRun()}
			var mu sync.Mutex
			note := func(name string) { mu.Lock(); defer mu.Unlock(); run.log = append(run.log, name) }
			failures, crashed := 2, false
			workflow := func(ctx *Context) error {
				got, err := run.tried(ctx, func(ctx *Context) (string, error) {
					a, err := Step(ctx, "reserve", func(*Context) (string, error) { note("a"); return "a", nil })
					if err != nil {
						return "", err
					}
					b, err := Step(ctx, "reserve", func(*Context) (string, error) {
						if failures--; failures >= 0 {
							return "", errTry
						}
						note("b")
						return "b", nil
					})
					if err != nil {
						if crash && !crashed {
							crashed = true
							panic(workerCrash{})
						}
						return "", err
					}
					return a + b, nil
				})
				if err != nil {
					return err
				}
				c, err := Step(ctx, "reserve", func(*Context) (string, error) { note("c"); return "c", nil })
				if err == nil && got+c != "abc" {
					err = fmt.Errorf("the steps got %q", got+c)
				}
				return err
			}
			var err error
			for ended := false; !ended; {
				func() {
					defer func() { _ = recover() }()
					err = workflow(newContext(context.Background(), Invocation{ID: "run-1", RunID: "run-1", ComponentName: "research", ComponentType: ComponentTypeWorkflow}, writer, "project-1"))
					ended = true
				}()
			}
			if err != nil {
				t.Fatal(err)
			}
			run.want(t, "a", "b", "c")
		})
	}
}

// Two steps that are tried again at the same time keep to their own.
func TestStepsTriedAgainAtTheSameTimeWithoutDurableSteps(t *testing.T) {
	ctx := newContext(context.Background(), Invocation{ID: "run-1", RunID: "run-1", ComponentName: "research", ComponentType: ComponentTypeWorkflow}, nil, "")
	ctx.shared.registry = retryRegistry(t)
	var group sync.WaitGroup
	for branch := range 8 {
		group.Go(func() {
			got, err := StepWithKey(ctx, "charge", fmt.Sprint(branch), func(ctx *Context) (int, error) {
				got, err := Step(ctx, "inner", func(*Context) (int, error) { return branch, nil })
				if err == nil && ctx.Attempt() < 2 {
					err = errTry
				}
				return got, err
			})
			if err != nil || got != branch {
				t.Errorf("branch %d got %d, %v", branch, got, err)
			}
		})
	}
	group.Wait()
}

type memoizingCheckpointWriter struct {
	mu      sync.Mutex
	outputs map[string][]byte
}

func (w *memoizingCheckpointWriter) Checkpoint(_ context.Context, req *pb.CheckpointRequest) (*pb.CheckpointResponse, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	checkpoint := req.GetCheckpoint()
	switch checkpoint.GetType() {
	case pb.CheckpointType_CHECKPOINT_TYPE_STEP_COMPLETED:
		w.outputs[checkpoint.GetStepKey()] = checkpoint.GetPayload()
	case pb.CheckpointType_CHECKPOINT_TYPE_STEP_STARTED:
		if output, ok := w.outputs[checkpoint.GetStepKey()]; ok {
			return &pb.CheckpointResponse{Memoized: true, CachedOutput: output}, nil
		}
	}
	return &pb.CheckpointResponse{}, nil
}

func (*memoizingCheckpointWriter) FindByStepKey(context.Context, *pb.FindByStepKeyRequest) (*pb.FindByStepKeyResponse, error) {
	return &pb.FindByStepKeyResponse{}, nil
}

// Earlier versions gave the steps inside one with retries new numbers on each try.
// The latest answer can then be for a later try of an inner step that finished,
// whose result would hide it.
func TestARunThatAskedInAnInnerStepTwiceOnAnEarlierVersion(t *testing.T) {
	id := func(parent, key string) string {
		return activationID("project-1", "run-1", parent, pb.ActivationKind_ACTIVATION_KIND_STEP, key)
	}
	outer := id("", "step:outer:0")
	first, second := id(outer, "step:confirm:0"), id(outer, "step:confirm:1")
	const completed, ready = pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED, pb.ActivationStatus_ACTIVATION_STATUS_RETRY_READY
	for name, test := range map[string]struct {
		// The attempts that the outer step and the first inner step had.
		outer, first uint32
		// numbered says that the pause names its questions, as later versions did.
		numbered, further, stops bool
	}{
		"0.14.1":                                {outer: 1, first: 2, stops: true},
		"0.14.1, further inside":                {outer: 1, first: 2, further: true, stops: true},
		"0.14.1, recorded with one write":       {outer: 1, first: 1, stops: true},
		"with numbers in each step":             {outer: 1, first: 2, numbered: true, stops: true},
		"further inside, with numbers":          {outer: 1, first: 2, numbered: true, further: true, stops: true},
		"on the outer step's first attempt":     {outer: 0, first: 2, numbered: true},
		"further inside, on its first attempt":  {outer: 0, first: 2, numbered: true, further: true},
		"recorded with one write, with numbers": {outer: 1, first: 1, numbered: true, stops: true},
	} {
		t.Run(name, func(t *testing.T) {
			run := &triedRun{pausingRun: newPausingRun()}
			firstPlace, place := first, second
			if test.further {
				firstPlace, place = id(first, "step:ask:0"), id(second, "step:ask:0")
			}
			events := `{"0":"yes"}`
			if test.numbered {
				events = fmt.Sprintf(`{"0":"yes","q:0":%q,"q:1":%q}`, questionID(firstPlace, 0), questionID(place, 0))
			}
			run.metadata = map[string]string{
				"pause_reason": "user_input_required", "pause_index": "1", "user_response": "no", "question": "Charge?",
				"step_parent_correlation_id": place, "workflow_correlation_id": "workflow-1", "step_events": events,
			}
			run.runtime.before("", "step:outer:0", pb.ActivationKind_ACTIVATION_KIND_STEP, ready, "")
			run.runtime.before(outer, "step:confirm:0", pb.ActivationKind_ACTIVATION_KIND_STEP, completed, `"yes"`)
			run.runtime.before(outer, "step:confirm:1", pb.ActivationKind_ACTIVATION_KIND_STEP, ready, "")
			run.runtime.attempts[outer], run.runtime.attempts[first] = test.outer, test.first
			tries := 0
			err := run.finish(t, func(ctx *Context) error {
				_, err := run.tried(ctx, func(ctx *Context) (string, error) {
					ask := func(ctx *Context) (string, error) { return run.ask(ctx, "Charge?") }
					confirm := ask
					if test.further {
						confirm = func(ctx *Context) (string, error) { return Step(ctx, "ask", ask) }
					}
					for range 2 {
						answer, err := Step(ctx, "confirm", confirm)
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
			if !test.stops {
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

// An answer to a question asked before the step with retries can't be hidden by
// what finished inside that step.
func TestAStepThatIsTriedAgainAfterAQuestionInAnother(t *testing.T) {
	for name, test := range map[string]struct{ earlier, further bool }{
		"on this version":                 {},
		"on this version, further inside": {further: true},
		"on 0.14.1":                       {earlier: true},
	} {
		t.Run(name, func(t *testing.T) {
			run := &triedRun{pausingRun: newPausingRun(), answers: []string{"yes", "no"}}
			crashes := 0
			workflow := func(ctx *Context) error {
				if _, err := run.ask(ctx, "Start?"); err != nil {
					return err
				}
				confirm := func(ctx *Context) (string, error) { return run.ask(ctx, "Charge?") }
				if test.further {
					ask := confirm
					confirm = func(ctx *Context) (string, error) { return Step(ctx, "ask", ask) }
				}
				answer, err := Step(ctx, "confirm", confirm)
				if err != nil {
					return err
				}
				_, err = run.tried(ctx, func(ctx *Context) (string, error) {
					if test.earlier {
						run.metadata["step_events"] = `{"0":"yes"}`
					}
					crash := func(times int) {
						if crashes < times {
							crashes++
							panic(workerCrash{})
						}
					}
					_, err := Step(ctx, "reserve", func(*Context) (string, error) {
						crash(1)
						run.log = append(run.log, "reserve")
						return "", nil
					})
					if err != nil {
						return "", err
					}
					crash(2)
					return "", run.did(ctx, "answer "+answer, nil)
				})
				return err
			}
			if err := run.finish(t, workflow); err != nil {
				t.Fatal(err)
			}
			run.want(t, "reserve", "answer no")
		})
	}
}

// The run's first question was in the workflow. The second is the only one asked
// inside a step, so a step that finished hides no answer to it. A third can be the
// second one in another try, also when the finished step is on its first attempt.
func TestARunThatAskedInTheWorkflowFirstOnAnEarlierVersion(t *testing.T) {
	for name, fails := range map[string]bool{"then once in a step": false, "then in two tries of a step": true} {
		t.Run(name, func(t *testing.T) {
			run := &triedRun{pausingRun: newPausingRun(), answers: []string{"yes", "yes", "no"}}
			run.writes = true
			outer := activationID("project-1", "run-1", "", pb.ActivationKind_ACTIVATION_KIND_STEP, "step:outer:0")
			place := activationID("project-1", "run-1", outer, pb.ActivationKind_ACTIVATION_KIND_STEP, "step:confirm:0")
			run.asked = []string{"Start?", "Charge?"}
			run.metadata = map[string]string{
				"pause_reason": "user_input_required", "pause_index": "1", "user_response": "no", "question": "Charge?",
				"step_parent_correlation_id": place, "workflow_correlation_id": "workflow-1", "step_events": `{"0":"yes"}`,
			}
			run.runtime.before("", "step:outer:0", pb.ActivationKind_ACTIVATION_KIND_STEP, pb.ActivationStatus_ACTIVATION_STATUS_RETRY_READY, "")
			run.runtime.attempts[outer] = 1
			finished := "step:reserve:0"
			if fails {
				finished = "step:confirm:0"
				run.metadata["pause_index"], run.metadata["step_events"] = "2", `{"0":"yes","1":"yes"}`
				run.metadata["step_parent_correlation_id"] = activationID("project-1", "run-1", outer, pb.ActivationKind_ACTIVATION_KIND_STEP, "step:confirm:1")
			}
			run.runtime.before(outer, finished, pb.ActivationKind_ACTIVATION_KIND_STEP, pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED, `"yes"`)
			err := run.finish(t, func(ctx *Context) error {
				if _, err := run.ask(ctx, "Start?"); err != nil {
					return err
				}
				_, err := run.tried(ctx, func(ctx *Context) (string, error) {
					if !fails {
						if err := run.did(ctx, "reserve", nil); err != nil {
							return "", err
						}
					}
					answer, err := Step(ctx, "confirm", func(ctx *Context) (string, error) { return run.ask(ctx, "Charge?") })
					if err != nil {
						return "", err
					}
					return "", run.did(ctx, "answer "+answer, nil)
				})
				return err
			})
			if fails {
				if !errors.Is(err, ErrNondeterministicReplay) {
					t.Errorf("error = %v, want ErrNondeterministicReplay", err)
				}
				run.want(t)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			run.want(t, "answer no")
		})
	}
}
