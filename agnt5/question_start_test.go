package agnt5

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// The runtime gives a step that paused another attempt when the run goes on. The
// step has as many tries as if it hadn't paused, and a lost worker takes one.
func TestAPauseDoesntUseUpATry(t *testing.T) {
	for name, pause := range map[string]func(*triedRun, *Context) error{
		"question": func(run *triedRun, ctx *Context) error { _, err := run.ask(ctx, "Charge?"); return err },
		"question in a step inside it": func(run *triedRun, ctx *Context) error {
			_, err := Step(ctx, "confirm", func(ctx *Context) (string, error) { return run.ask(ctx, "Charge?") })
			return err
		},
		"sleep": func(_ *triedRun, ctx *Context) error { return ctx.Sleep(time.Second) },
		"two of them": func(run *triedRun, ctx *Context) error {
			if err := ctx.Sleep(time.Second); err != nil {
				return err
			}
			_, err := run.ask(ctx, "Charge?")
			return err
		},
	} {
		for _, crash := range []bool{false, true} {
			t.Run(name+map[bool]string{true: ", worker lost"}[crash], func(t *testing.T) {
				eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
					run := start("yes")
					// Counting the pauses would also make the wait before the next try long.
					run.config = StepConfig{MaxAttempts: 2, InitialInterval: time.Millisecond, MaxInterval: time.Hour, Backoff: "exponential", Multiplier: 1e9}
					failed, crashed := 0, false
					began := time.Now()
					err := run.finish(t, func(ctx *Context) error {
						_, err := run.tried(ctx, func(ctx *Context) (string, error) {
							if err := pause(run, ctx); err != nil {
								return "", err
							}
							if crash && !crashed {
								crashed = true
								panic(workerCrash{})
							}
							if failed++; failed == 1 {
								return "", errTry
							}
							return "charged", nil
						})
						return err
					})
					if crash {
						if !errors.Is(err, errTry) || failed != 1 {
							t.Fatalf("failed %d times: %v, want the lost worker to use up a try", failed, err)
						}
						return
					}
					if err != nil || failed != 2 {
						t.Fatalf("%d tries: %v", failed, err)
					}
					if waited := time.Since(began); waited > 10*time.Second {
						t.Fatalf("waited %s for the second try", waited)
					}
				})
			})
		}
	}
}

// After a timer the runtime also sends what the question before it saved. Each
// pause must still leave the step its tries, wherever a worker is lost.
func TestAQuestionASleepAndAnotherQuestionUseUpNoTry(t *testing.T) {
	const places = 5
	eachRuntime(t, func(t *testing.T, keepsAnswer bool) {
		for _, inside := range []bool{false, true} {
			for crashAt := range places + 1 {
				t.Run(fmt.Sprintf("in steps inside=%t/crash at %d", inside, crashAt), func(t *testing.T) {
					eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
						run, failed, lost := start("yes", "blue"), false, false
						run.keepsAnswer = keepsAnswer
						// One for the failure, one for the lost worker, and the last.
						run.config = StepConfig{MaxAttempts: 3}
						if crashAt == places {
							run.config.MaxAttempts = 2
						}
						crash := func(place int) {
							if place == crashAt && !lost {
								lost = true
								panic(workerCrash{})
							}
						}
						ask := func(ctx *Context, name, prompt string) (string, error) {
							if !inside {
								return run.ask(ctx, prompt)
							}
							return Step(ctx, name, func(ctx *Context) (string, error) { return run.ask(ctx, prompt) })
						}
						err := run.finish(t, func(ctx *Context) error {
							_, err := run.tried(ctx, func(ctx *Context) (string, error) {
								crash(0)
								charge, err := ask(ctx, "confirm", "Charge?")
								if err != nil {
									return "", err
								}
								crash(1)
								if err := ctx.Sleep(time.Second); err != nil {
									return "", err
								}
								crash(2)
								colour, err := ask(ctx, "choose", "Which colour?")
								if err != nil {
									return "", err
								}
								crash(3)
								if charge != "yes" || colour != "blue" {
									t.Errorf("the answers are %q and %q", charge, colour)
								}
								if !failed {
									failed = true
									return "", errTry
								}
								crash(4)
								run.log = append(run.log, "charged")
								return "", nil
							})
							return err
						})
						if err != nil {
							t.Fatal(err)
						}
						run.wantAsked(t, "Charge?", "Which colour?")
						run.want(t, "wait 1s", "charged")
						if lost != (crashAt < places) {
							t.Errorf("worker lost = %t", lost)
						}
					})
				})
			}
		}
	})
}

// A step that is recorded with one write reports its start when it runs for long.
// A sleep can begin just then, and must know whether the runtime got the start.
func TestASleepWaitsForAStartThatIsBeingRecorded(t *testing.T) {
	due := make(chan time.Time)
	close(due)
	previous := lateBeginTimer
	lateBeginTimer = func() (<-chan time.Time, func() bool) { return due, func() bool { return true } }
	t.Cleanup(func() { lateBeginTimer = previous })
	run := &triedRun{pausingRun: newPausingRun(), config: StepConfig{MaxAttempts: 2}, declare: true}
	run.writes = true
	sent := make(chan struct{})
	run.onStart = func() { close(sent); time.Sleep(50 * time.Millisecond) }
	failed := 0
	err := run.finish(t, func(ctx *Context) error {
		_, err := run.tried(ctx, func(ctx *Context) (string, error) {
			<-sent
			if err := ctx.Sleep(time.Second); err != nil {
				return "", err
			}
			if failed++; failed == 1 {
				return "", errTry
			}
			return "charged", nil
		})
		return err
	})
	if err != nil || failed != 2 {
		t.Fatalf("%d tries: %v", failed, err)
	}
}

// The question can be asked when the run is tried again: that its step's start
// couldn't be recorded says nothing about the step.
func TestAStepWhoseQuestionCouldntBeAskedHasNoOutcome(t *testing.T) {
	fakeLateBeginClock(t)
	for name, step := range map[string]func(*triedRun, *Context, func(*Context) (string, error)) error{
		"a step": func(_ *triedRun, ctx *Context, ask func(*Context) (string, error)) error {
			_, err := Step(ctx, "ask", ask)
			return err
		},
		"a step inside another": func(_ *triedRun, ctx *Context, ask func(*Context) (string, error)) error {
			_, err := Step(ctx, "outer", func(ctx *Context) (string, error) { return Step(ctx, "ask", ask) })
			return err
		},
		"a step on its last try": func(run *triedRun, ctx *Context, ask func(*Context) (string, error)) error {
			_, err := run.tried(ctx, ask)
			return err
		},
		"a step with tries left": func(run *triedRun, ctx *Context, ask func(*Context) (string, error)) error {
			run.config.MaxAttempts = 9
			_, err := run.tried(ctx, ask)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			run := &triedRun{pausingRun: newPausingRun(), answers: []string{"yes"}, declare: true, config: StepConfig{MaxAttempts: 1}}
			run.writes, run.startsRefused = true, 1
			workflow := func(ctx *Context) error {
				return step(run, ctx, func(ctx *Context) (string, error) { return run.ask(ctx, "Go on?") })
			}
			if _, err := run.dispatch(t, workflow); err == nil || IsWaitingForUserInput(err) {
				t.Fatalf("err = %v, want the refusal", err)
			}
			if err := run.finish(t, workflow); err != nil {
				t.Fatalf("the run can't ask when it is tried again: %v", err)
			}
			run.wantAsked(t, "Go on?")
		})
	}
}

type modelThatConfirms struct{ told []string }

func (m *modelThatConfirms) Generate(_ context.Context, request GenerateRequest) (GenerateResponse, error) {
	if last := request.Messages[len(request.Messages)-1]; last.Role == MessageRoleTool {
		m.told = append(m.told, last.Content)
		return GenerateResponse{Content: "went ahead"}, nil
	}
	return GenerateResponse{ToolCalls: []ToolCall{{ID: "call-1", Name: "confirm", Arguments: map[string]any{}}}}, nil
}

// A model that reads that the question failed can decide to go on without it.
func TestAnAgentStopsWhenItsQuestionCouldntBeAsked(t *testing.T) {
	fakeLateBeginClock(t)
	model := &modelThatConfirms{}
	agent, err := NewAgent("careful", WithAgentModel(model), WithAgentTools(Tool{
		Name: "confirm", DisableDurableActivation: true,
		Handler: func(ctx context.Context, _ map[string]any) (any, error) {
			return ctx.(*Context).AskUser(UserInputRequest{Prompt: "Go on?"})
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	run := newPausingRun()
	run.writes, run.startsRefused = true, 1
	_, err = run.dispatch(t, func(ctx *Context) error {
		_, err := Step(ctx, "agent", func(ctx *Context) (AgentResult, error) { return agent.Run(ctx, AgentInput{Message: "go"}) })
		return err
	})
	if err == nil || len(model.told) > 0 {
		t.Fatalf("err = %v, and the model read %q", err, model.told)
	}
}

// Only a start that the runtime grants makes it safe to ask. Any other answer says
// that this attempt isn't the one that runs the step.
func TestNothingIsAskedWhenTheStartOfItsStepIsntGranted(t *testing.T) {
	for _, outcome := range []pb.BeginActivationOutcome{
		pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_WAIT,
		pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CONFLICT,
		pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CANCELLED,
		pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_UNKNOWN_OUTCOME,
		pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY,
	} {
		t.Run(outcome.String(), func(t *testing.T) {
			client := &writesEngineClient{
				answer: lateBeginRecordsNothing(func(int, *pb.RunActivationWrites, *pb.ActivationWrite) *pb.ActivationWriteResult {
					t.Error("the step got an outcome")
					return &pb.ActivationWriteResult{}
				}),
				beginAnswer: func(request *pb.BeginActivationRequest) *pb.BeginActivationResponse {
					return &pb.BeginActivationResponse{
						Outcome:      outcome,
						ActivationId: stepActivationID(request.GetRunId(), request.GetStableKey()),
						Attempt:      1,
					}
				},
			}
			ctx := newWritesTestContext(client, "run-1", true)
			_, err := Step(ctx, "ask", func(ctx *Context) (string, error) {
				return ctx.AskUser(UserInputRequest{Prompt: "Go on?"})
			})
			if !questionNotAsked(err) || !errors.Is(err, ErrActivationContended) {
				t.Errorf("err = %v, want that nothing was asked", err)
			}
			for _, event := range ctx.Events() {
				if event.Type == "approval.requested" || event.Type == "workflow.paused" {
					t.Errorf("sent %s", event.Type)
				}
			}
		})
	}
}

// Recording the start takes a call to the runtime, and another step can begin
// meanwhile. The pause would cut it off, so the question waits for it too.
func TestAQuestionWaitsForAStepThatBeginsWhileItsStartIsRecorded(t *testing.T) {
	fakeLateBeginClock(t)
	run := newPausingRun()
	run.writes = true
	var workflow *Context
	asked, begun, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var finishedFirst bool
	run.onStart = func() {
		go func() {
			defer close(finished)
			_, _ = Step(workflow, "beside", func(*Context) (string, error) {
				close(begun)
				// Runs until the question waits for it, or has gone out without waiting.
				for {
					activity := workflow.shared.activity
					activity.mu.Lock()
					waiting := len(activity.pausing) > 0
					activity.mu.Unlock()
					select {
					case <-asked:
						return "", nil
					default:
					}
					if waiting {
						finishedFirst = true
						return "done", nil
					}
					time.Sleep(time.Millisecond)
				}
			})
		}()
		<-begun
	}
	_, err := run.dispatch(t, func(ctx *Context) error {
		workflow = ctx
		_, err := Step(ctx, "ask", func(ctx *Context) (string, error) {
			defer close(asked)
			return ctx.AskUser(UserInputRequest{Prompt: "Go on?"})
		})
		return err
	})
	<-finished
	if !IsWaitingForUserInput(err) {
		t.Fatalf("err = %v, want the pause", err)
	}
	if !finishedFirst {
		t.Fatal("the run paused while the step beside it was still running")
	}
}
