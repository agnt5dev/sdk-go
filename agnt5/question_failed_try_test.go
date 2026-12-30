package agnt5

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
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

// planningModel plans another amount each time it is called.
func planningModel(plan func(amount string) GenerateResponse) LanguageModel {
	calls := 0
	return modelFunc(func(context.Context) (GenerateResponse, error) {
		calls++
		return plan([]string{"10", "1000", "5"}[min(calls, 3)-1]), nil
	})
}

func plannedText(amount string) GenerateResponse { return GenerateResponse{Content: amount} }

// A model call or an agent that a step makes itself has a new number in the next
// try. The resumed run starts with the first number, so it would plan the first
// charge again, which has a yes, and never read the no to the second one.
func TestATryThatAsksAfterAModelCallThatIsNotKeptStopsBeforeItAsks(t *testing.T) {
	stops := func(t *testing.T, run *triedRun, err error) {
		t.Helper()
		if !errors.Is(err, ErrNondeterministicReplay) || !strings.Contains(err.Error(), "step of its own") {
			t.Errorf("error = %v, want ErrNondeterministicReplay with what to do", err)
		}
		if len(run.asked) != 1 {
			t.Errorf("the run asked %q", run.asked)
		}
		run.want(t)
	}
	for name, planner := range map[string]func(*testing.T) func(*Context) (string, error){
		"a model call": func(*testing.T) func(*Context) (string, error) {
			model := planningModel(plannedText)
			return func(ctx *Context) (string, error) {
				plan, err := ctx.Generate(model, GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Content: "Plan"}}})
				return plan.Content, err
			}
		},
		"an agent": func(t *testing.T) func(*Context) (string, error) {
			agent, err := NewAgent("planner", WithAgentModel(planningModel(plannedText)))
			if err != nil {
				t.Fatal(err)
			}
			return func(ctx *Context) (string, error) {
				plan, err := agent.Run(ctx, AgentInput{Message: "Plan"})
				return plan.Response, err
			}
		},
		"a child agent": func(t *testing.T) func(*Context) (string, error) {
			agent, err := NewAgent("planner", WithAgentModel(planningModel(plannedText)))
			if err != nil {
				t.Fatal(err)
			}
			return func(ctx *Context) (string, error) {
				plan, err := runDelegatedChild(ctx, agent, AgentInput{Message: "Plan"}, ChildJoinPolicyRequired)
				return plan.Response, err
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			eachChargingRun(t, func(t *testing.T, start func(...string) *chargingRun) {
				run := start("yes", "no", "no")
				run.amount = planner(t)
				stops(t, run.triedRun, run.finish(t, run.workflow))
			})
		})
	}
	// The agent must stop too. Its model would go on without the person.
	t.Run("an agent with a tool that asks", func(t *testing.T) {
		eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
			run, failed, turn := start("yes", "no", "no"), false, 0
			model := planningModel(func(amount string) GenerateResponse {
				return GenerateResponse{ToolCalls: []ToolCall{{ID: "call-" + amount, Name: "confirm", Arguments: map[string]any{"amount": amount}}}}
			})
			confirm, err := NewTool("confirm", func(ctx context.Context, input map[string]any) (any, error) {
				return run.ask(ctx.(*Context), fmt.Sprintf("Charge %v?", input["amount"]))
			}, WithoutDurableToolActivation())
			if err != nil {
				t.Fatal(err)
			}
			agent, err := NewAgent("charger", WithAgentTools(confirm), WithAgentModel(modelFunc(func(ctx context.Context) (GenerateResponse, error) {
				if turn++; turn%2 == 0 {
					return GenerateResponse{Content: "asked"}, nil
				}
				return model.Generate(ctx, GenerateRequest{})
			})))
			if err != nil {
				t.Fatal(err)
			}
			stops(t, run, run.finish(t, func(ctx *Context) error {
				_, err := run.tried(ctx, func(ctx *Context) (string, error) {
					result, err := agent.Run(ctx, AgentInput{Message: "Charge"})
					if err != nil {
						return "", err
					}
					if !failed {
						failed = true
						return "", errTry
					}
					run.log = append(run.log, fmt.Sprintf("charged after %v", result.ToolCallDetails[0].Result))
					return "", nil
				})
				return err
			}))
		})
	})
}

// A call that failed runs again when the run is resumed, or its failure comes back.
// Neither is the call that the question is about.
func TestATryThatAsksAfterAModelCallThatFailedBeforeStopsBeforeItAsks(t *testing.T) {
	for _, policy := range []RecoveryPolicy{RecoveryPolicyUnknownOutcome, RecoveryPolicyIdempotentRetry} {
		t.Run(string(policy), func(t *testing.T) {
			eachChargingRun(t, func(t *testing.T, start func(...string) *chargingRun) {
				run, calls := start("yes", "no"), 0
				run.failed = true
				model := modelFunc(func(context.Context) (GenerateResponse, error) {
					if calls++; calls == 1 {
						return GenerateResponse{}, errTry
					}
					return plannedText(fmt.Sprint(calls)), nil
				})
				run.amount = func(ctx *Context) (string, error) {
					plan, err := ctx.Generate(model, GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Content: "Plan"}}, RecoveryPolicy: policy})
					return plan.Content, err
				}
				if err := run.finish(t, run.workflow); !errors.Is(err, ErrNondeterministicReplay) {
					t.Errorf("error = %v, want ErrNondeterministicReplay", err)
				}
				run.wantAsked(t)
				run.want(t)
			})
		})
	}
}

// These don't depend on a number that a resumed run gives to something else.
func TestATryWithAModelCallGoesOnWhenItsQuestionIsSafe(t *testing.T) {
	generate := func(ctx *Context, model LanguageModel) (string, error) {
		plan, err := ctx.Generate(model, GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Content: "Plan"}}})
		return plan.Content, err
	}
	for name, test := range map[string]struct {
		amount  func(LanguageModel, *chargingRun) func(*Context) (string, error)
		answers []string
		asked   []string
		log     []string
	}{
		"in a step of its own": {
			func(model LanguageModel, _ *chargingRun) func(*Context) (string, error) {
				return func(ctx *Context) (string, error) {
					return Step(ctx, "plan", func(ctx *Context) (string, error) { return generate(ctx, model) })
				}
			},
			[]string{"yes"}, []string{"Charge 10?"}, []string{"charged 10"},
		},
		"with a question that has its answer": {
			func(model LanguageModel, _ *chargingRun) func(*Context) (string, error) {
				return func(ctx *Context) (string, error) { _, err := generate(ctx, model); return "10", err }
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
					_, err := generate(ctx, model)
					return "10", err
				}
			},
			[]string{"yes", "yes", "yes"}, []string{"Charge 10?", "Try again?", "Charge 10?"}, []string{"charged 10"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			eachChargingRun(t, func(t *testing.T, start func(...string) *chargingRun) {
				run := start(test.answers...)
				run.amount = test.amount(planningModel(plannedText), run)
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
