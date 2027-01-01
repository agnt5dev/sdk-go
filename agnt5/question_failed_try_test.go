package agnt5

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// chargingRun asks before each charge. The first charge fails, and the next try
// is for another amount.
type chargingRun struct {
	*triedRun
	failed bool
	// inside asks in a step of its own, which fails with the charge.
	inside bool
	// amount says what to charge in this try.
	amount func(*Context) (string, error)
}

func (r *chargingRun) workflow(ctx *Context) error {
	charge := func(ctx *Context, amount string) (string, error) {
		answer, err := r.ask(ctx, "Charge "+amount+"?")
		if err != nil || answer != "yes" {
			return answer, err
		}
		if !r.failed {
			r.failed = true
			return "", errTry
		}
		r.log = append(r.log, "charged "+amount)
		return "", nil
	}
	_, err := r.tried(ctx, func(ctx *Context) (string, error) {
		amount, err := r.amount(ctx)
		if err != nil {
			return "", err
		}
		if r.inside {
			return Step(ctx, "charge", func(ctx *Context) (string, error) { return charge(ctx, amount) })
		}
		return charge(ctx, amount)
	})
	return err
}

func eachChargingRun(t *testing.T, test func(*testing.T, func(answers ...string) *chargingRun)) {
	for _, inside := range []bool{false, true} {
		t.Run(fmt.Sprintf("inner step=%t", inside), func(t *testing.T) {
			eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
				test(t, func(answers ...string) *chargingRun {
					return &chargingRun{triedRun: start(answers...), inside: inside}
				})
			})
		})
	}
}

// The run can pause between a try that failed and the next question. The yes
// that the failed try used isn't for that question.
func TestAnAnswerThatAFailedTryUsedIsNotForAnotherQuestionAfterAPause(t *testing.T) {
	for name, between := range map[string]func(*chargingRun, *Context) error{
		"a pause": func(_ *chargingRun, ctx *Context) error { return ctx.Sleep(time.Second) },
		"a question in an inner step": func(run *chargingRun, ctx *Context) error {
			_, err := Step(ctx, "pick", func(ctx *Context) (string, error) { return run.ask(ctx, "Which card?") })
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			eachChargingRun(t, func(t *testing.T, start func(...string) *chargingRun) {
				asked, answers := []string{"Charge 10?", "Charge 1000?"}, []string{"yes", "no"}
				if name != "a pause" {
					asked, answers = []string{"Charge 10?", "Which card?", "Charge 1000?"}, []string{"yes", "visa", "no"}
				}
				run := start(answers...)
				run.amount = func(ctx *Context) (string, error) {
					if !run.failed {
						return "10", nil
					}
					return "1000", between(run, ctx)
				}
				if err := run.finish(t, run.workflow); err != nil {
					t.Fatal(err)
				}
				run.wantAsked(t, asked...)
				for _, did := range run.log {
					if strings.HasPrefix(did, "charged") {
						t.Fatalf("the run did %q after a no", did)
					}
				}
			})
		})
	}
	t.Run("an answer in the try after it", func(t *testing.T) {
		// The third try pauses too. Neither yes is for it.
		eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
			run, amounts, tries := start("yes", "yes", "no"), []string{"10", "100", "1000"}, 0
			err := run.finish(t, func(ctx *Context) error {
				_, err := run.tried(ctx, func(ctx *Context) (string, error) {
					for range tries {
						if err := ctx.Sleep(time.Second); err != nil {
							return "", err
						}
					}
					answer, err := run.ask(ctx, "Charge "+amounts[min(tries, 2)]+"?")
					if err == nil && answer == "yes" {
						tries++
						err = errTry
					}
					return answer, err
				})
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			run.wantAsked(t, "Charge 10?", "Charge 100?", "Charge 1000?")
		})
	})
}

// A try can fail before it gets to the question that has an answer. The next try
// asks something else, in the step itself or in one inside it.
func TestAnAnswerThatAFailedTryNeverReadIsNotForAnotherQuestion(t *testing.T) {
	for _, between := range []string{"a pause", "a question in an inner step", "a pause, without the names of the steps"} {
		for _, depth := range []int{0, 1, 2} {
			t.Run(fmt.Sprintf("%s/%d steps inside", between, depth), func(t *testing.T) {
				eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
					asked, answers := []string{"Charge 10?", "Charge 1000?"}, []string{"yes", "no"}
					if between == "a question in an inner step" {
						asked, answers = []string{"Charge 10?", "Which card?", "Charge 1000?"}, []string{"yes", "visa", "no"}
					}
					run, failed := start(answers...), false
					if between == "a pause, without the names of the steps" {
						run.earlier = func(metadata map[string]string) {
							metadata["step_events"] = dropEvents(t, metadata["step_events"], withinKeyPrefix)
						}
					}
					err := run.finish(t, func(ctx *Context) error {
						_, err := run.tried(ctx, func(ctx *Context) (string, error) {
							amount := "10"
							if len(run.asked) > 0 {
								if amount = "1000"; !failed {
									failed = true
									return "", errTry
								}
								var err error
								if between != "a question in an inner step" {
									err = ctx.Sleep(time.Second)
								} else {
									_, err = Step(ctx, "pick", func(ctx *Context) (string, error) { return run.ask(ctx, "Which card?") })
								}
								if err != nil {
									return "", err
								}
							}
							charge := func(ctx *Context) (string, error) {
								answer, err := run.ask(ctx, "Charge "+amount+"?")
								if err == nil && answer == "yes" {
									run.log = append(run.log, "charged "+amount)
								}
								return answer, err
							}
							for range depth {
								inner := charge
								charge = func(ctx *Context) (string, error) { return Step(ctx, "charge", inner) }
							}
							return charge(ctx)
						})
						return err
					})
					if err != nil {
						t.Fatal(err)
					}
					run.wantAsked(t, asked...)
					if between != "a question in an inner step" {
						run.want(t, "wait 1s")
					} else {
						run.want(t)
					}
				})
			})
		}
	}
}

// Only the step whose try failed asks again. The one around it didn't fail, so
// its question keeps its answer when the text holds a time.
func TestAFailedTryLeavesTheAnswersOfOtherStepsAlone(t *testing.T) {
	for _, inside := range []bool{false, true} {
		t.Run(fmt.Sprintf("inner step=%t", inside), func(t *testing.T) {
			eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
				run, dispatch, failed := start("yes", "yes", "no"), 0, false
				charge, err := NewStep("charge", func(ctx *Context, _ string) (string, error) {
					amount := "10"
					if len(run.asked) > 1 {
						if amount = "1000"; !failed {
							failed = true
							return "", errTry
						}
						if err := ctx.Sleep(time.Second); err != nil {
							return "", err
						}
					}
					return run.ask(ctx, "Charge "+amount+"?")
				}, StepConfig{MaxAttempts: 9})
				if err != nil {
					t.Fatal(err)
				}
				err = run.finish(t, func(ctx *Context) error {
					dispatch++
					_, err := run.tried(ctx, func(ctx *Context) (string, error) {
						around := func(ctx *Context) (string, error) {
							if _, err := run.ask(ctx, fmt.Sprintf("Go on at 12:0%d?", dispatch)); err != nil {
								return "", err
							}
							return charge.Execute(ctx, "", "k")
						}
						if inside {
							return Step(ctx, "around", around)
						}
						return around(ctx)
					})
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				run.wantAsked(t, "Go on at 12:01?", "Charge 10?", "Charge 1000?")
				run.want(t, "wait 1s")
			})
		})
	}
}

// A runtime without durable steps remembers steps by key alone.
func TestAnAnswerThatAFailedTryUsedIsNotForAnotherQuestionWithoutDurableSteps(t *testing.T) {
	run := &chargingRun{triedRun: &triedRun{pausingRun: newPausingRun()}}
	run.amount = func(ctx *Context) (string, error) {
		if !run.failed {
			return "10", nil
		}
		_, err := Step(ctx, "pick", func(ctx *Context) (string, error) { return run.ask(ctx, "Which card?") })
		return "1000", err
	}
	for _, answer := range []string{"yes", "visa", "no", ""} {
		err := run.workflow(newContext(context.Background(), Invocation{RunID: "run-1", Metadata: run.metadata}, nil, ""))
		var waiting *WaitingForUserInputError
		if !errors.As(err, &waiting) {
			if err != nil {
				t.Fatal(err)
			}
			break
		}
		run.asked = append(run.asked, waiting.Request.Prompt)
		run.metadata = maps.Clone(waiting.pause)
		run.metadata["user_response"] = answer
	}
	run.wantAsked(t, "Charge 10?", "Which card?", "Charge 1000?")
	run.want(t)
}

// There a step is known by its keys, which can hold spaces.
func TestAnAnswerThatAFailedTryNeverReadIsNotForAnotherQuestionWithoutDurableSteps(t *testing.T) {
	run, failed := &triedRun{pausingRun: newPausingRun()}, false
	workflow := func(ctx *Context) error {
		_, err := run.tried(ctx, func(ctx *Context) (string, error) {
			amount := "10"
			if len(run.asked) > 0 {
				if amount = "1000"; !failed {
					failed = true
					return "", errTry
				}
				if _, err := Step(ctx, "pick", func(ctx *Context) (string, error) { return run.ask(ctx, "Which card?") }); err != nil {
					return "", err
				}
			}
			return Step(ctx, "charge the card", func(ctx *Context) (string, error) { return run.ask(ctx, "Charge "+amount+"?") })
		})
		return err
	}
	for _, answer := range []string{"yes", "visa", "no", ""} {
		err := workflow(newContext(context.Background(), Invocation{RunID: "run-1", Metadata: run.metadata}, nil, ""))
		var waiting *WaitingForUserInputError
		if !errors.As(err, &waiting) {
			if err != nil {
				t.Fatal(err)
			}
			break
		}
		run.asked = append(run.asked, waiting.Request.Prompt)
		run.metadata = maps.Clone(waiting.pause)
		run.metadata["user_response"] = answer
	}
	run.wantAsked(t, "Charge 10?", "Which card?", "Charge 1000?")
}

// Nobody is asked the same twice, and a run that an earlier version paused goes
// on: it doesn't say which answers a failed try used.
func TestAFailedTryAndAPauseKeepTheAnswerToTheSameQuestion(t *testing.T) {
	for name, earlier := range map[string]func(*testing.T, string) string{
		"this version":                           nil,
		"0.14.1":                                 func(t *testing.T, events string) string { return keepEvents(t, events, "") },
		"the version before answers were marked": func(t *testing.T, events string) string { return dropEvents(t, events, usedKeyPrefix) },
	} {
		t.Run(name, func(t *testing.T) {
			eachChargingRun(t, func(t *testing.T, start func(...string) *chargingRun) {
				run := start("yes")
				if run.inside && name == "0.14.1" {
					t.Skip("the run stops, as that version doesn't say which step asked")
				}
				if earlier != nil {
					run.earlier = func(metadata map[string]string) {
						metadata["step_events"] = earlier(t, metadata["step_events"])
					}
				}
				run.amount = func(ctx *Context) (string, error) {
					if !run.failed {
						return "10", nil
					}
					return "10", ctx.Sleep(time.Second)
				}
				if err := run.finish(t, run.workflow); err != nil {
					t.Fatal(err)
				}
				run.wantAsked(t, "Charge 10?")
				run.want(t, "wait 1s", "charged 10")
			})
		})
	}
}

// A question's text can hold a time. No try failed after the latest answer, so
// it is for the question in that place.
func TestAQuestionWithATimeInItsTextKeepsItsAnswerInAStepWithRetries(t *testing.T) {
	for _, failsFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("after a failed try=%t", failsFirst), func(t *testing.T) {
			eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
				run, dispatch, failed := start("yes", "yes"), 0, !failsFirst
				err := run.finish(t, func(ctx *Context) error {
					dispatch++
					_, err := run.tried(ctx, func(ctx *Context) (string, error) {
						answer, err := run.ask(ctx, fmt.Sprintf("Go on at 12:0%d?", dispatch))
						if err != nil || answer != "yes" {
							return answer, err
						}
						if !failed {
							failed = true
							return "", errTry
						}
						if err := ctx.Sleep(time.Second); err != nil {
							return "", err
						}
						run.log = append(run.log, "went on")
						return "", nil
					})
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				if failsFirst {
					// The next try asks something else than the first question.
					run.wantAsked(t, "Go on at 12:01?", "Go on at 12:02?")
				} else {
					run.wantAsked(t, "Go on at 12:01?")
				}
				run.want(t, "wait 1s", "went on")
			})
		})
	}
}

// planner calls a model that plans another amount each time.
type planner struct {
	calls int
	plan  func(amount string) GenerateResponse
}

func (p *planner) Generate(context.Context, GenerateRequest) (GenerateResponse, error) {
	p.calls++
	amount := []string{"10", "1000", "5"}[min(p.calls, 3)-1]
	if p.plan != nil {
		return p.plan(amount), nil
	}
	return GenerateResponse{Content: amount}, nil
}

// generate calls a model in the step that ctx is of.
func generate(ctx *Context, model LanguageModel, prompt string, policy RecoveryPolicy) (string, error) {
	answer, err := ctx.Generate(model, GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Content: prompt}}, RecoveryPolicy: policy})
	return answer.Content, err
}

// A model call or an agent that a step makes itself has a new number in the next
// try. A run that is resumed goes on from the calls of the try it paused in. With
// those of the first try it would charge 10 on the yes to that, after a no to 1000.
func TestAResumedRunGoesOnFromTheModelCallsOfTheTryItPausedIn(t *testing.T) {
	agent := func(t *testing.T, model LanguageModel, tools ...Tool) *Agent {
		agent, err := NewAgent("planner", WithAgentModel(model), WithAgentTools(tools...))
		if err != nil {
			t.Fatal(err)
		}
		return agent
	}
	for name, plan := range map[string]func(*testing.T, *planner) func(*Context) (string, error){
		"a model call": func(_ *testing.T, model *planner) func(*Context) (string, error) {
			return func(ctx *Context) (string, error) { return generate(ctx, model, "Plan", "") }
		},
		"an agent": func(t *testing.T, model *planner) func(*Context) (string, error) {
			agent := agent(t, model)
			return func(ctx *Context) (string, error) {
				plan, err := agent.Run(ctx, AgentInput{Message: "Plan"})
				return plan.Response, err
			}
		},
		"a child agent": func(t *testing.T, model *planner) func(*Context) (string, error) {
			agent := agent(t, model)
			return func(ctx *Context) (string, error) {
				plan, err := runDelegatedChild(ctx, agent, AgentInput{Message: "Plan"}, ChildJoinPolicyRequired)
				return plan.Response, err
			}
		},
	} {
		for _, second := range []string{"yes", "no"} {
			t.Run(name+"/"+second, func(t *testing.T) {
				eachChargingRun(t, func(t *testing.T, start func(...string) *chargingRun) {
					run, model := start("yes", second), &planner{}
					run.amount = plan(t, model)
					if err := run.finish(t, run.workflow); err != nil {
						t.Fatal(err)
					}
					run.wantAsked(t, "Charge 10?", "Charge 1000?")
					if second == "yes" {
						run.want(t, "charged 1000")
					} else {
						run.want(t)
					}
					if model.calls != 2 {
						t.Errorf("the model was called %d times", model.calls)
					}
				})
			})
		}
	}
	t.Run("an agent with a tool that asks", func(t *testing.T) {
		eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
			run, failed := start("yes", "no"), false
			confirm, err := NewTool("confirm", func(ctx context.Context, input map[string]any) (any, error) {
				return run.ask(ctx.(*Context), fmt.Sprintf("Charge %v?", input["amount"]))
			}, WithoutDurableToolActivation())
			if err != nil {
				t.Fatal(err)
			}
			amounts := &planner{plan: func(amount string) GenerateResponse {
				return GenerateResponse{ToolCalls: []ToolCall{{ID: "call-" + amount, Name: "confirm", Arguments: map[string]any{"amount": amount}}}}
			}}
			agent := agent(t, promptModel(func(ctx context.Context, request GenerateRequest) (GenerateResponse, error) {
				if last := request.Messages[len(request.Messages)-1]; last.Role == MessageRoleTool {
					return GenerateResponse{Content: last.Content}, nil
				}
				return amounts.Generate(ctx, request)
			}), confirm)
			err = run.finish(t, func(ctx *Context) error {
				_, err := run.tried(ctx, func(ctx *Context) (string, error) {
					result, err := agent.Run(ctx, AgentInput{Message: "Charge"})
					if err != nil || result.Response != "yes" {
						return "", err
					}
					if !failed {
						failed = true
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
			run.wantAsked(t, "Charge 10?", "Charge 1000?")
			run.want(t)
		})
	})
}

type promptModel func(context.Context, GenerateRequest) (GenerateResponse, error)

func (m promptModel) Generate(ctx context.Context, request GenerateRequest) (GenerateResponse, error) {
	return m(ctx, request)
}

// The question can be the first of the run, with a text that is always the same.
// A run that an earlier version paused starts with the first call, as before.
func TestATryAsksForTheFirstTimeAfterItsModelCall(t *testing.T) {
	for _, counted := range []bool{true, false} {
		t.Run(fmt.Sprintf("counted=%t", counted), func(t *testing.T) {
			eachChargingRun(t, func(t *testing.T, start func(...string) *chargingRun) {
				run, posts, published := start("yes"), 0, "1000"
				if !counted {
					published = "10"
					run.earlier = func(metadata map[string]string) {
						metadata["step_events"] = dropEvents(t, metadata["step_events"], callsKeyPrefix)
					}
				}
				model := &planner{}
				err := run.finish(t, func(ctx *Context) error {
					_, err := run.tried(ctx, func(ctx *Context) (string, error) {
						draft, err := generate(ctx, model, "Draft", "")
						if err != nil {
							return "", err
						}
						if posts++; posts == 1 {
							return "", errTry
						}
						ask := func(ctx *Context) (string, error) { return run.ask(ctx, "Publish?") }
						if run.inside {
							_, err = Step(ctx, "confirm", ask)
						} else {
							_, err = ask(ctx)
						}
						if err == nil {
							run.log = append(run.log, "published "+draft)
						}
						return "", err
					})
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				run.wantAsked(t, "Publish?")
				run.want(t, "published "+published)
				if model.calls != 2 {
					t.Errorf("the model was called %d times", model.calls)
				}
			})
		})
	}
}

// The call that failed isn't made again when the run is resumed, and its failure
// doesn't come back.
func TestAModelCallThatFailedInAnEarlierTryIsLeftAlone(t *testing.T) {
	for _, policy := range []RecoveryPolicy{RecoveryPolicyUnknownOutcome, RecoveryPolicyIdempotentRetry} {
		t.Run(string(policy), func(t *testing.T) {
			eachChargingRun(t, func(t *testing.T, start func(...string) *chargingRun) {
				run, calls := start("yes"), 0
				run.failed = true
				model := modelFunc(func(context.Context) (GenerateResponse, error) {
					if calls++; calls == 1 {
						return GenerateResponse{}, errTry
					}
					return GenerateResponse{Content: fmt.Sprint(calls)}, nil
				})
				run.amount = func(ctx *Context) (string, error) { return generate(ctx, model, "Plan", policy) }
				if err := run.finish(t, run.workflow); err != nil {
					t.Fatal(err)
				}
				run.wantAsked(t, "Charge 2?")
				run.want(t, "charged 2")
			})
		})
	}
}

// Both steps have failed tries and pauses, and each calls two models itself.
func TestEachStepWithRetriesCountsItsOwnModelCalls(t *testing.T) {
	for _, keyed := range []bool{true, false} {
		t.Run(fmt.Sprintf("inner step keyed=%t", keyed), func(t *testing.T) {
			eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
				run, calls := start("ok", "ok", "ok", "ok", "ok", "ok", "ok", "ok"), map[string]int{}
				var last map[string]string
				// plan notes what each call said the first time. A resumed run gets the same.
				plan := func(ctx *Context, where, name string) error {
					model := modelFunc(func(context.Context) (GenerateResponse, error) {
						calls[where+name]++
						return GenerateResponse{Content: fmt.Sprintf("%s %s %d", where, name, calls[where+name])}, nil
					})
					said, err := ctx.Generate(model, GenerateRequest{Model: name, Messages: []Message{{Role: MessageRoleUser, Content: where}}})
					last[where+name] = said.Content
					return err
				}
				failures := map[string]int{"outer": 2, "inner": 2}
				step := func(where string, middle func(*Context) error) func(*Context) (string, error) {
					return func(ctx *Context) (string, error) {
						for _, name := range []string{"a", "b", "a"} {
							if err := plan(ctx, where, name); err != nil {
								return "", err
							}
						}
						if err := middle(ctx); err != nil {
							return "", err
						}
						said := last[where+"a"] + ", " + last[where+"b"]
						if answer, err := ctx.AskUser(UserInputRequest{Prompt: said + "?"}); err != nil || answer != "ok" {
							return answer, err
						}
						if failures[where]--; failures[where] >= 0 {
							return "", errTry
						}
						run.log = append(run.log, said)
						return "", nil
					}
				}
				inner := step("inner", func(*Context) error { return nil })
				declared, err := NewStep("inner", func(ctx *Context, _ string) (string, error) { return inner(ctx) }, StepConfig{MaxAttempts: 9})
				if err != nil {
					t.Fatal(err)
				}
				worker := NewWorker("tries-test")
				for _, name := range []string{"outer", "inner"} {
					if err := RegisterFunction(worker, name, func(*Context, int) (int, error) { return 0, nil }, WithRetry(9, 0, 0), WithBackoff("constant", 1)); err != nil {
						t.Fatal(err)
					}
				}
				err = run.finish(t, func(ctx *Context) error {
					ctx.shared.registry, last = worker.registry, map[string]string{}
					_, err := run.tried(ctx, step("outer", func(ctx *Context) error {
						if keyed {
							_, err := declared.Execute(ctx, "", "k")
							return err
						}
						_, err := Step(ctx, "inner", inner)
						return err
					}))
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				run.wantAsked(t,
					"inner a 2, inner b 1?", "inner a 4, inner b 2?", "inner a 6, inner b 3?",
					"outer a 2, outer b 1?", "outer a 4, outer b 2?", "outer a 6, outer b 3?")
				run.want(t, "inner a 6, inner b 3", "outer a 6, outer b 3")
				if want := map[string]int{"innera": 6, "innerb": 3, "outera": 6, "outerb": 3}; !maps.Equal(calls, want) {
					t.Errorf("the models were called %v, want %v", calls, want)
				}
			})
		})
	}
}

// The inner step used its tries up, so the next try of the outer one runs it again
// under another key. Its calls are counted by that.
func TestAStepThatIsRunAgainCountsItsModelCallsAnew(t *testing.T) {
	eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
		run, calls := start("yes"), 0
		model := modelFunc(func(context.Context) (GenerateResponse, error) {
			calls++
			return GenerateResponse{Content: fmt.Sprint(calls)}, nil
		})
		worker := NewWorker("tries-test")
		for name, tries := range map[string]int{"outer": 9, "inner": 2} {
			if err := RegisterFunction(worker, name, func(*Context, int) (int, error) { return 0, nil }, WithRetry(tries, 0, 0), WithBackoff("constant", 1)); err != nil {
				t.Fatal(err)
			}
		}
		err := run.finish(t, func(ctx *Context) error {
			ctx.shared.registry = worker.registry
			_, err := run.tried(ctx, func(ctx *Context) (string, error) {
				return Step(ctx, "inner", func(ctx *Context) (string, error) {
					plan, err := generate(ctx, model, "Plan", "")
					if err != nil {
						return "", err
					}
					if calls < 4 {
						return "", errTry
					}
					if _, err := run.ask(ctx, "Charge "+plan+"?"); err != nil {
						return "", err
					}
					run.log = append(run.log, "charged "+plan)
					return "", nil
				})
			})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		run.wantAsked(t, "Charge 4?")
		run.want(t, "charged 4")
	})
}

// Calls of the same prompt can finish in any order. No run stops.
func TestParallelModelCallsInAStepWithRetriesGoOn(t *testing.T) {
	for _, agents := range []bool{false, true} {
		for _, fails := range []bool{false, true} {
			t.Run(fmt.Sprintf("agents=%t/after a failed try=%t", agents, fails), func(t *testing.T) {
				for range 100 {
					run, failed := &triedRun{pausingRun: newPausingRun(), answers: []string{"yes"}, declare: true}, !fails
					var calls atomic.Int32
					model := modelFunc(func(context.Context) (GenerateResponse, error) {
						calls.Add(1)
						time.Sleep(10 * time.Microsecond)
						return GenerateResponse{Content: "ok"}, nil
					})
					agent, err := NewAgent("reviewer", WithAgentModel(model))
					if err != nil {
						t.Fatal(err)
					}
					err = run.finish(t, func(ctx *Context) error {
						_, err := run.tried(ctx, func(ctx *Context) (string, error) {
							var group sync.WaitGroup
							errs := make([]error, 10)
							for i := range errs {
								group.Go(func() {
									if agents {
										_, errs[i] = agent.Run(ctx, AgentInput{Message: "Review"})
									} else {
										_, errs[i] = generate(ctx, model, "Review", "")
									}
								})
							}
							group.Wait()
							if err := errors.Join(errs...); err != nil {
								return "", err
							}
							if !failed {
								failed = true
								return "", errTry
							}
							return run.ask(ctx, "Publish?")
						})
						return err
					})
					if err != nil {
						t.Fatal(err)
					}
					if want := map[bool]int32{false: 10, true: 20}[fails]; calls.Load() != want {
						t.Fatalf("the model was called %d times, want %d", calls.Load(), want)
					}
				}
			})
		}
	}
}

// A goroutine can outlive its try. When the run is resumed it isn't there, so it
// must not have taken a number that the next try's calls are counted by.
func TestAModelCallFromATryThatFailedDoesNotShiftTheNextTry(t *testing.T) {
	eachChargingRun(t, func(t *testing.T, start func(...string) *chargingRun) {
		run, model, dispatch, late := start("yes", "no"), &planner{}, 0, (func())(nil)
		other := modelFunc(func(context.Context) (GenerateResponse, error) { return GenerateResponse{Content: "late"}, nil })
		run.amount = func(ctx *Context) (string, error) {
			if late != nil {
				late()
				late = nil
			} else if dispatch == 2 {
				release, done := make(chan bool), make(chan error)
				go func() {
					<-release
					_, err := generate(ctx, other, "Something else", "")
					done <- err
				}()
				late = func() {
					close(release)
					if err := <-done; err != nil {
						t.Error(err)
					}
				}
			}
			return generate(ctx, model, "Plan", "")
		}
		err := run.finish(t, func(ctx *Context) error { dispatch++; return run.workflow(ctx) })
		if err != nil {
			t.Fatal(err)
		}
		run.wantAsked(t, "Charge 10?", "Charge 1000?")
		run.want(t)
	})
}

// What finished keeps its result, and a question that has an answer isn't asked.
func TestATryWithAModelCallAsksNoMoreThanItMust(t *testing.T) {
	for name, test := range map[string]struct {
		amount  func(LanguageModel, *chargingRun) func(*Context) (string, error)
		answers []string
		asked   []string
		log     []string
	}{
		"in a step of its own": {
			func(model LanguageModel, _ *chargingRun) func(*Context) (string, error) {
				return func(ctx *Context) (string, error) {
					return Step(ctx, "plan", func(ctx *Context) (string, error) { return generate(ctx, model, "Plan", "") })
				}
			},
			[]string{"yes"}, []string{"Charge 10?"}, []string{"charged 10"},
		},
		"with a question that has its answer": {
			func(model LanguageModel, _ *chargingRun) func(*Context) (string, error) {
				return func(ctx *Context) (string, error) { _, err := generate(ctx, model, "Plan", ""); return "10", err }
			},
			[]string{"yes"}, []string{"Charge 10?"}, []string{"charged 10"},
		},
		"after the new question": {
			func(model LanguageModel, run *chargingRun) func(*Context) (string, error) {
				return func(ctx *Context) (string, error) {
					if run.failed {
						if _, err := run.ask(ctx, "Try again?"); err != nil {
							return "", err
						}
					}
					_, err := generate(ctx, model, "Plan", "")
					return "10", err
				}
			},
			[]string{"yes", "yes", "yes"}, []string{"Charge 10?", "Try again?", "Charge 10?"}, []string{"charged 10"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			eachChargingRun(t, func(t *testing.T, start func(...string) *chargingRun) {
				run := start(test.answers...)
				run.amount = test.amount(&planner{}, run)
				if err := run.finish(t, run.workflow); err != nil {
					t.Fatal(err)
				}
				if run.inside {
					// The question in the inner step is the first there again.
					test.asked = test.asked[:min(2, len(test.asked))]
				}
				run.wantAsked(t, test.asked...)
				run.want(t, test.log...)
			})
		})
	}
}

// The tools that ask for an agent, and durable ones, can't ask inside a step at
// all. So no answer of theirs can be taken for another.
func TestAnAgentInAStepWithRetriesCannotAskWithTheseTools(t *testing.T) {
	for name, tool := range map[string]Tool{"request_approval": RequestApprovalTool(), "a durable tool": askingTool(t)} {
		t.Run(name, func(t *testing.T) {
			eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
				run, agent := start(), pausingAgent(t, tool, map[string]any{"action": "Charge"})
				err := run.finish(t, func(ctx *Context) error {
					_, err := run.tried(ctx, func(ctx *Context) (string, error) {
						_, err := agent.Run(ctx, AgentInput{Message: "Charge"})
						return "", err
					})
					return err
				})
				if !errors.Is(err, ErrToolCannotPause) {
					t.Fatalf("error = %v, want ErrToolCannotPause", err)
				}
				run.wantAsked(t)
			})
		})
	}
}

// Its model could go on without the person.
func TestAnAgentStopsWhenAToolCannotTellWhoseAnAnswerIs(t *testing.T) {
	tool, err := NewTool("confirm", func(context.Context, map[string]any) (any, error) {
		return nil, newActivationError(ActivationErrorNondeterministicReplay, unknownQuestionMessage, "", 0, nil)
	}, WithoutDurableToolActivation())
	if err != nil {
		t.Fatal(err)
	}
	ctx := newActivationTestContext(&recordingActivationWriter{})
	if result, err := pausingAgent(t, tool, nil).Run(ctx, AgentInput{Message: "Charge"}); !errors.Is(err, ErrNondeterministicReplay) {
		t.Fatalf("result = %q, error = %v, want ErrNondeterministicReplay", result.Response, err)
	}
}

// dropEvents leaves out the entries of a pause that start with prefix.
func dropEvents(t *testing.T, events, prefix string) string {
	t.Helper()
	var all map[string]*string
	if err := json.Unmarshal([]byte(events), &all); err != nil {
		t.Fatal(err)
	}
	maps.DeleteFunc(all, func(key string, _ *string) bool { return strings.HasPrefix(key, prefix) })
	payload, err := json.Marshal(all)
	if err != nil {
		t.Fatal(err)
	}
	return string(payload)
}
