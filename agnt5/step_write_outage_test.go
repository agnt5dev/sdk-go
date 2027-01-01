package agnt5

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (r *outageRuntime) WriteActivations(ctx context.Context, request *pb.WriteActivationsRequest, opts ...grpc.CallOption) (*pb.WriteActivationsResponse, error) {
	var records []string
	for _, run := range request.GetRuns() {
		for _, write := range run.GetWrites() {
			outcome := "begun"
			if write.GetCompleted() != nil {
				outcome = "completed"
			} else if write.GetFailed() != nil {
				outcome = "failed"
			}
			records = append(records, write.GetBegin().GetDisplayName()+" written "+outcome)
		}
	}
	if err := r.call(ctx, "write", records...); err != nil {
		return nil, err
	}
	return r.writesEngineClient.WriteActivations(ctx, request, opts...)
}

// runStepWriteJob runs a pull job whose steps are recorded with step writes.
func runStepWriteJob(t *testing.T, runtime *outageRuntime, handler func(*Context) (string, error)) error {
	t.Helper()
	return runPullJob(t, t.Context(), runtime, handler, activationWritesV1Capability)
}

// neverAnswers makes the runtime unreachable for the given operations.
func (r *outageRuntime) neverAnswers(ops ...string) {
	r.fail = func(op string, _ int) (error, bool) {
		if slices.Contains(ops, op) {
			return errNotSent, false
		}
		return nil, false
	}
}

func TestStepWriteSurvivesAnOutage(t *testing.T) {
	for _, op := range []string{"events", "write"} {
		for _, outage := range []time.Duration{25 * time.Second, 280 * time.Second} {
			t.Run(fmt.Sprintf("%s/%v", op, outage), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					runtime := &outageRuntime{}
					runtime.awayFor(op, outage)
					ran := 0
					err := runStepWriteJob(t, runtime, func(ctx *Context) (string, error) {
						return Step(ctx, "load", func(*Context) (string, error) { ran++; return "loaded", nil })
					})
					if want := runBegins + ", load written completed, " + runEnds; err != nil || ran != 1 || runtime.recorded() != want {
						t.Fatalf("job = %v after %d runs of the body, journal = %s\nwant %s", err, ran, runtime.recorded(), want)
					}
					requireCloseSends(t, runtime.sends(op))
				})
			})
		}
	}
}

// An event ahead of a step is never lost. The runtime can't tell a repeat from
// a second event, so one whose answer was lost is there twice.
func TestEventsBeforeAStepWriteGoAgainWhenTheirAnswerWasLost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &outageRuntime{}
		runtime.fail = func(op string, send int) (error, bool) {
			if op == "events" && send == 1 {
				return errAnswerLost, true
			}
			return nil, false
		}
		err := runStepWriteJob(t, runtime, oneStep)
		if want := runBegins + ", " + runBegins + ", load written completed, " + runEnds; err != nil || runtime.recorded() != want {
			t.Fatalf("job = %v, journal = %s\nwant %s", err, runtime.recorded(), want)
		}
	})
}

// requireAttemptOver checks that a job ended after the limit with nothing
// reported about its run.
func requireAttemptOver(t *testing.T, runtime *outageRuntime, err error, took time.Duration) {
	t.Helper()
	if err != nil {
		t.Errorf("job = %v; an error ends the worker's other jobs", err)
	}
	if took != stepWriteSettleFor {
		t.Errorf("the attempt ended after %v, want %v", took, stepWriteSettleFor)
	}
	if len(runtime.sends("job")) != 0 {
		t.Errorf("the job was completed")
	}
	if strings.Contains(runtime.recorded(), "failed") || strings.Contains(runtime.recorded(), "completed") {
		t.Errorf("the journal has an outcome: %s", runtime.recorded())
	}
}

func TestAttemptEndsWhenAStepNeverSettles(t *testing.T) {
	tests := map[string]func(*outageRuntime){
		"the write":          func(r *outageRuntime) { r.neverAnswers("write") },
		"the events":         func(r *outageRuntime) { r.neverAnswers("events") },
		"a write that hangs": func(r *outageRuntime) { r.hang = "write" },
		"events that hang":   func(r *outageRuntime) { r.hang = "events" },
		"the events, then the write": func(r *outageRuntime) {
			start := time.Now()
			r.fail = func(op string, _ int) (error, bool) {
				if op == "write" || op == "events" && time.Since(start) < 200*time.Second {
					return errNotSent, false
				}
				return nil, false
			}
		},
	}
	for name, away := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logged := captureActivationWritesLog(t)
				runtime := &outageRuntime{}
				away(runtime)
				start := time.Now()
				var took time.Duration
				var stepErr error
				ran, cleaned := 0, false
				err := runStepWriteJob(t, runtime, func(ctx *Context) (string, error) {
					defer func() { cleaned, took = true, time.Since(start) }()
					_, stepErr = Step(ctx, "load", func(*Context) (string, error) { ran++; return "loaded", nil })
					return "", stepErr
				})
				requireAttemptOver(t, runtime, err, took)
				if !errors.Is(stepErr, ErrStaleActivationAuthority) || ran != 1 || !cleaned {
					t.Fatalf("step = %v after %d runs of its body, cleaned up = %v", stepErr, ran, cleaned)
				}
				for _, want := range []string{"run run-1", `"step:load:0"`, "5m0s", "without reporting a failure"} {
					if !strings.Contains(stepErr.Error(), want) || !strings.Contains(logged(), want) {
						t.Fatalf("%q is missing in the error or the log:\n%v\n%s", want, stepErr, logged())
					}
				}
			})
		})
	}
}

// Once the attempt is over nothing the handler does counts.
func TestHandlerCannotGoOnAfterItsAttemptEnded(t *testing.T) {
	type laterStep func(name string) error
	tests := map[string]func(ctx *Context, step laterStep) (string, error){
		"ignores the error": func(_ *Context, step laterStep) (string, error) {
			_ = step("first")
			_ = step("second")
			return "done", nil
		},
		"returns another error": func(_ *Context, step laterStep) (string, error) {
			_ = step("first")
			return "", errors.New("something else")
		},
		"panics": func(_ *Context, step laterStep) (string, error) {
			panic(step("first"))
		},
		"recovers from its panic": func(_ *Context, step laterStep) (string, error) {
			func() {
				defer func() { _ = recover() }()
				panic(step("first"))
			}()
			_ = step("second")
			return "done", nil
		},
		"tries the step again": func(_ *Context, step laterStep) (string, error) {
			for range 3 {
				if step("first") == nil {
					break
				}
			}
			return "done", nil
		},
		"uses a goroutine": func(_ *Context, step laterStep) (string, error) {
			_ = step("first")
			done := make(chan error)
			go func() { done <- step("second") }()
			<-done
			return "done", nil
		},
		"steps in a step": func(ctx *Context, step laterStep) (string, error) {
			return Step(ctx, "outer", func(*Context) (string, error) {
				_ = step("first")
				return "done", nil
			})
		},
		"cleans up with a step": func(_ *Context, step laterStep) (string, error) {
			defer func() { _ = step("second") }()
			return "", step("first")
		},
		"pauses": func(ctx *Context, step laterStep) (string, error) {
			_ = step("first")
			return "", ctx.Sleep(time.Hour)
		},
		"asks": func(ctx *Context, step laterStep) (string, error) {
			_ = step("first")
			return ctx.AskUser(UserInputRequest{Prompt: "Go on?"})
		},
		"runs a tool": func(ctx *Context, step laterStep) (string, error) {
			_ = step("first")
			_, _ = invokeAgentTool(ctx, Tool{Name: "second", Handler: func(context.Context, map[string]any) (any, error) {
				return nil, step("second")
			}}, "call-1", nil)
			return "done", nil
		},
	}
	for name, handler := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				captureActivationWritesLog(t)
				runtime := &outageRuntime{}
				runtime.neverAnswers("write")
				start := time.Now()
				var took time.Duration
				var second atomic.Int32
				first := 0
				err := runStepWriteJob(t, runtime, func(ctx *Context) (string, error) {
					defer func() { took = time.Since(start) }()
					return handler(ctx, func(name string) error {
						_, err := Step(ctx, name, func(*Context) (string, error) {
							if name == "first" {
								first++
							} else {
								second.Add(1)
							}
							return "", nil
						})
						if err == nil {
							t.Errorf("step %s gave a result that wasn't recorded", name)
						}
						return err
					})
				})
				requireAttemptOver(t, runtime, err, took)
				if first != 1 || second.Load() != 0 {
					t.Fatalf("the first step's body ran %d times and a later one's %d, want 1 and 0", first, second.Load())
				}
				if begins := len(runtime.sends("begin")); name != "steps in a step" && begins != 0 {
					t.Fatalf("%d classic begins after the attempt ended", begins)
				}
			})
		})
	}
}

// Steps in goroutines that wait for the same partition end together.
func TestParallelStepsEndWithTheirAttempt(t *testing.T) {
	for _, op := range []string{"events", "write"} {
		t.Run(op, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				captureActivationWritesLog(t)
				runtime := &outageRuntime{}
				runtime.neverAnswers(op)
				start := time.Now()
				var took time.Duration
				err := runStepWriteJob(t, runtime, func(ctx *Context) (string, error) {
					var group sync.WaitGroup
					for i := range 5 {
						group.Go(func() {
							time.Sleep(time.Duration(i) * 10 * time.Millisecond)
							if _, err := Step(ctx, fmt.Sprint("step-", i), func(*Context) (string, error) { return "", nil }); err == nil {
								t.Errorf("step %d gave a result that wasn't recorded", i)
							}
						})
					}
					group.Wait()
					took = time.Since(start)
					return "done", nil
				})
				requireAttemptOver(t, runtime, err, took)
			})
		})
	}
}

func TestParallelStepsSurviveAnOutage(t *testing.T) {
	for _, capability := range []string{activationWritesV1Capability, ""} {
		synctest.Test(t, func(t *testing.T) {
			runtime := &outageRuntime{}
			runtime.awayFor("events", 20*time.Second)
			var ran atomic.Int32
			err := runPullJob(t, t.Context(), runtime, func(ctx *Context) (string, error) {
				var group sync.WaitGroup
				for i := range 5 {
					group.Go(func() {
						_ = ctx.Emit(Event{Type: "custom.note"})
						if _, err := Step(ctx, fmt.Sprint("step-", i), func(*Context) (string, error) { ran.Add(1); return "", nil }); err != nil {
							t.Errorf("step %d: %v", i, err)
						}
					})
				}
				group.Wait()
				return "done", nil
			}, capability)
			journal := runtime.recorded()
			if err != nil || ran.Load() != 5 || !strings.HasPrefix(journal, runBegins) || !strings.HasSuffix(journal, runEnds) ||
				strings.Count(journal, "custom.note") != 5 || strings.Count(journal, " completed") != 5 {
				t.Fatalf("job = %v after %d bodies, journal = %s", err, ran.Load(), journal)
			}
		})
	}
}

// A long step is ended too, when its start can't be recorded.
func TestAttemptEndsWhileAStepRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		captureActivationWritesLog(t)
		runtime := &outageRuntime{}
		runtime.neverAnswers("write")
		start := time.Now()
		var took time.Duration
		err := runStepWriteJob(t, runtime, func(ctx *Context) (string, error) {
			return Step(ctx, "long", func(ctx *Context) (string, error) {
				select {
				case <-ctx.Done():
				case <-time.After(time.Hour):
				}
				took = time.Since(start) - lateStartedAfter
				return "late", nil
			})
		})
		requireAttemptOver(t, runtime, err, took)
	})
}

func TestStepWriteStopsWithItsAttempt(t *testing.T) {
	for _, how := range []string{"lost lease", "cancel", "shutdown"} {
		for _, op := range []string{"events", "write"} {
			t.Run(how+"/"+op, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					journal := stopsDuringTheWait(t, how, op, activationWritesV1Capability)
					if strings.Contains(journal, "failed") {
						t.Fatalf("a failure was recorded after the attempt ended: %s", journal)
					}
				})
			})
		}
	}
}

func TestPermanentRefusalOfAStepWriteFailsAtOnce(t *testing.T) {
	for _, op := range []string{"events", "write"} {
		t.Run(op, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runtime := &outageRuntime{}
				runtime.fail = func(sent string, _ int) (error, bool) {
					if sent == op {
						return status.Error(codes.InvalidArgument, "no"), false
					}
					return nil, false
				}
				start := time.Now()
				err := runStepWriteJob(t, runtime, oneStep)
				if err != nil || time.Since(start) != 0 || len(runtime.sends(op)) != 1 || !strings.HasSuffix(runtime.recorded(), "run.failed") {
					t.Fatalf("job = %v after %v and %d sends, journal = %s", err, time.Since(start), len(runtime.sends(op)), runtime.recorded())
				}
			})
		})
	}
}

// A call that carries the writes of two runs goes on while one of them waits,
// and ends when neither does.
func TestStepWriteCallEndsWithItsLastWaitingStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, stopFirst := context.WithCancel(t.Context())
		second, stopSecond := context.WithCancel(t.Context())
		defer stopFirst()
		defer stopSecond()
		ctx, done := stepWriteCallContext([]*runWriteBatch{
			{writes: []*queuedActivationWrite{{ctx: first}}},
			{writes: []*queuedActivationWrite{{ctx: second}}},
		})
		defer done()
		stopFirst()
		synctest.Wait()
		if ctx.Err() != nil {
			t.Fatal("the call ended while a step waited for it")
		}
		stopSecond()
		synctest.Wait()
		if ctx.Err() == nil {
			t.Fatal("the call goes on with no step waiting for it")
		}
	})
}
