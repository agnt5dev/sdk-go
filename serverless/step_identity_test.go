package serverless

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"
)

// identityRun plays the runtime's part for one workflow: it sends the saved
// steps back with every invocation and lets each pause elapse.
type identityRun struct {
	t       *testing.T
	handler *Handler
	saved   map[string]json.RawMessage
	ran     []string
	paused  []string
}

func newIdentityRun(t *testing.T, saved map[string]string, body func(*identityRun, *Context) (any, error)) *identityRun {
	t.Helper()
	run := &identityRun{t: t, handler: New(Options{AllowUnsigned: true}), saved: map[string]json.RawMessage{}}
	for key, value := range saved {
		run.saved[key] = json.RawMessage(value)
	}
	if err := RegisterWorkflow(run.handler, "wf", func(ctx *Context, _ struct{}) (any, error) { return body(run, ctx) }); err != nil {
		t.Fatal(err)
	}
	return run
}

// step runs a named step that notes it ran and returns result.
func (r *identityRun) step(ctx *Context, name, result string) (string, error) {
	return Step(ctx, name, func(context.Context) (string, error) {
		r.ran = append(r.ran, result)
		return result, nil
	})
}

type identityResponse struct {
	Status     string         `json:"status"`
	Output     any            `json:"output"`
	TimerKey   string         `json:"timer_key"`
	Error      map[string]any `json:"error"`
	Checkpoint struct {
		Steps map[string]json.RawMessage `json:"steps"`
	} `json:"checkpoint"`
}

func (r *identityRun) invoke() identityResponse {
	r.t.Helper()
	body := asRuntimeWrites(r.t, map[string]any{
		"component_type": "workflow", "component_name": "wf", "run_id": "r1", "input": map[string]any{},
		"checkpoint": map[string]any{"steps": r.saved},
	})
	var response identityResponse
	if err := json.Unmarshal(invoke(r.t, r.handler, string(body)).Body.Bytes(), &response); err != nil {
		r.t.Fatal(err)
	}
	if response.Status == "suspended" {
		r.saved = response.Checkpoint.Steps
		r.paused = append(r.paused, response.TimerKey)
	}
	return response
}

// asRuntimeWrites is the JSON the runtime sends. It decodes a checkpoint and
// writes it again, and unlike Go it leaves "&", "<" and ">" as they are, so a
// saved value comes back the same but its bytes may not.
func asRuntimeWrites(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var decoded any
	if err := decoder.Decode(&decoded); err != nil {
		t.Fatal(err)
	}
	var written bytes.Buffer
	encoder := json.NewEncoder(&written)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(decoded); err != nil {
		t.Fatal(err)
	}
	return written.Bytes()
}

// elapse moves every saved pause into the past, as waiting for it does.
func (r *identityRun) elapse() {
	for key, value := range r.saved {
		var started int64
		if json.Unmarshal(value, &started) == nil && started > 1_000_000 {
			r.saved[key] = json.RawMessage(fmt.Sprint(started - 2*time.Hour.Milliseconds()))
		}
	}
}

func (r *identityRun) finish() any {
	r.t.Helper()
	for range 12 {
		response := r.invoke()
		switch response.Status {
		case "completed":
			return response.Output
		case "suspended":
			r.elapse()
		default:
			r.t.Fatalf("response = %+v", response)
		}
	}
	r.t.Fatal("the run never ended")
	return nil
}

func wantEqual[T any](t *testing.T, what string, got, want T) {
	t.Helper()
	gotJSON, _ := json.Marshal(got)
	wantJSON, _ := json.Marshal(want)
	if string(gotJSON) != string(wantJSON) {
		t.Fatalf("%s = %s, want %s", what, gotJSON, wantJSON)
	}
}

// Every pause resumes in a new invocation, so this replays the run from after
// each step and each pause.
func TestTwoCallsOfOneNameAreTwoSteps(t *testing.T) {
	run := newIdentityRun(t, nil, func(r *identityRun, ctx *Context) (any, error) {
		var results []string
		for i := range 2 {
			result, err := r.step(ctx, "charge", fmt.Sprintf("charge-%d", i))
			if err != nil {
				return nil, err
			}
			results = append(results, result)
			if err := ctx.Sleep(time.Hour, "wait"); err != nil {
				return nil, err
			}
			if err := ctx.Sleep(time.Hour, ""); err != nil {
				return nil, err
			}
		}
		return results, nil
	})
	wantEqual(t, "output", run.finish(), any([]any{"charge-0", "charge-1"}))
	wantEqual(t, "steps that ran", run.ran, []string{"charge-0", "charge-1"})
	if len(run.paused) != 4 {
		t.Fatalf("paused at %v, want four pauses", run.paused)
	}
	if slices.Sort(run.paused); len(slices.Compact(run.paused)) != 4 {
		t.Fatalf("pauses share a timer key: %v", run.paused)
	}
}

// oldRun is a workflow whose second "charge" and second "wait" were answered
// from the first ones by the SDK version before.
func oldRun(r *identityRun, ctx *Context) (any, error) {
	first, err := r.step(ctx, "charge", "first")
	if err != nil {
		return nil, err
	}
	if err := ctx.Sleep(time.Hour, "wait"); err != nil {
		return nil, err
	}
	second, err := r.step(ctx, "charge", "second")
	if err != nil {
		return nil, err
	}
	if err := ctx.Sleep(time.Hour, "wait"); err != nil {
		return nil, err
	}
	ship, err := r.step(ctx, "ship", "ship-"+second)
	if err != nil {
		return nil, err
	}
	if err := ctx.Sleep(time.Hour, "wait-more"); err != nil {
		return nil, err
	}
	again, err := r.step(ctx, "ship", "ship-again")
	return []string{first, second, ship, again}, err
}

func TestRunInProgressKeepsItsOldAnswers(t *testing.T) {
	past := fmt.Sprint(time.Now().Add(-2 * time.Hour).UnixMilli())
	open := fmt.Sprint(time.Now().UnixMilli())
	for _, tc := range []struct {
		name   string
		saved  map[string]string
		ran    []string
		output []any
		paused []string
	}{
		{
			// "ship" was not reached, so its second call is a step of its own.
			"before the second call", map[string]string{"step:charge": `"old"`, "step:wait": past},
			[]string{"ship-old", "ship-again"}, []any{"old", "old", "ship-old", "ship-again"}, []string{"wait-more"},
		},
		{
			"after the second call", map[string]string{"step:charge": `"old"`, "step:wait": past, "step:ship": `"shipped"`, "step:wait-more": open},
			nil, []any{"old", "old", "shipped", "shipped"}, []string{"wait-more"},
		},
		{
			"in an open pause", map[string]string{"step:charge": `"old"`, "step:wait": open},
			[]string{"ship-old", "ship-again"}, []any{"old", "old", "ship-old", "ship-again"}, []string{"wait", "wait-more"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := newIdentityRun(t, tc.saved, oldRun)
			wantEqual(t, "output", run.finish(), any(tc.output))
			wantEqual(t, "steps that ran", run.ran, tc.ran)
			wantEqual(t, "pauses", run.paused, tc.paused)
		})
	}
}

func TestOpenPauseKeepsItsDeadline(t *testing.T) {
	started := time.Now().Add(-30 * time.Minute).UnixMilli()
	run := newIdentityRun(t, map[string]string{"step:wait": fmt.Sprint(started)}, func(_ *identityRun, ctx *Context) (any, error) {
		err := ctx.Sleep(time.Hour, "wait")
		var suspension *Suspension
		if errors.As(err, &suspension) && suspension.ReadyAtMS != started+time.Hour.Milliseconds() {
			return nil, fmt.Errorf("deadline moved to %d", suspension.ReadyAtMS)
		}
		return "done", err
	})
	if response := run.invoke(); response.Status != "suspended" {
		t.Fatalf("response = %+v", response)
	}
}

// The version before remembers a step by its bare name. A finished step must
// not run again there, whichever call it was the result of.
func TestSavedStepsAreFoundByTheVersionBefore(t *testing.T) {
	run := newIdentityRun(t, nil, func(r *identityRun, ctx *Context) (any, error) {
		_, err := Step(ctx, "charge", func(context.Context) (string, error) { return "", errors.New("declined") })
		if err == nil {
			return nil, errors.New("want the first charge declined")
		}
		if _, err := r.step(ctx, "charge", "charged"); err != nil {
			return nil, err
		}
		if _, err := r.step(ctx, "ship", "shipped"); err != nil {
			return nil, err
		}
		return nil, ctx.Sleep(time.Hour, "wait")
	})
	run.invoke()
	wantEqual(t, "charge", string(run.saved["step:charge"]), `"charged"`)
	wantEqual(t, "ship", string(run.saved["step:ship"]), `"shipped"`)
	if _, ok := run.saved["step:wait"]; !ok {
		t.Fatal("the pause would start again")
	}
}

// A step in a retry loop of the workflow's own must not run again once it
// succeeded, nor give its result to a later call.
func TestFailedCallIsNotTheNextOne(t *testing.T) {
	attempts := 0
	run := newIdentityRun(t, nil, func(r *identityRun, ctx *Context) (any, error) {
		var charged string
		for range 3 {
			result, err := Step(ctx, "charge", func(context.Context) (string, error) {
				attempts++
				if attempts == 1 {
					return "", errors.New("declined")
				}
				return fmt.Sprintf("charge-%d", attempts), nil
			})
			if err == nil {
				charged = result
				break
			}
			if err.Error() != "declined" {
				return nil, err
			}
		}
		if err := ctx.Sleep(time.Hour, "wait"); err != nil {
			return nil, err
		}
		again, err := r.step(ctx, "charge", "second order")
		return []string{charged, again}, err
	})
	wantEqual(t, "output", run.finish(), any([]any{"charge-2", "second order"}))
	if attempts != 2 {
		t.Fatalf("charged %d times, want the declined one and the paid one", attempts)
	}
}

// A step that ran into its own timeout failed like any other, and the workflow
// may have gone on from it. Only the end of the invocation itself is no failure.
func TestStepThatTimedOutIsNotTheNextOne(t *testing.T) {
	for _, failure := range []error{context.DeadlineExceeded, fmt.Errorf("charge: %w", context.Canceled)} {
		attempts := 0
		run := newIdentityRun(t, nil, func(_ *identityRun, ctx *Context) (any, error) {
			for {
				charged, err := Step(ctx, "charge", func(context.Context) (string, error) {
					if attempts++; attempts == 1 {
						return "", failure
					}
					return fmt.Sprintf("charge-%d", attempts), nil
				})
				if err == nil {
					return charged, ctx.Sleep(time.Hour, "wait")
				}
			}
		})
		wantEqual(t, "output", run.finish(), any("charge-2"))
		wantEqual(t, "attempts", attempts, 2)
	}
}

func TestStepCutOffWithItsInvocationIsNotAFailure(t *testing.T) {
	invocation, end := context.WithCancel(context.Background())
	ctx := &Context{Context: invocation}
	_, err := Step(ctx, "charge", func(ctx context.Context) (string, error) { end(); return "", ctx.Err() })
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if len(ctx.steps.values) != 0 {
		t.Fatalf("saved %v for a step that was cut off", ctx.steps.values)
	}
}

// A context made without a parent, as a test of a handler can, still works.
func TestStepFailsInAContextWithNoParent(t *testing.T) {
	if _, err := Step(&Context{}, "charge", func(context.Context) (string, error) { return "", errors.New("declined") }); err == nil || err.Error() != "declined" {
		t.Fatal(err)
	}
}

// A workflow that collects errors and goes on gives each item its own result.
func TestCollectedErrorsStayWithTheirItems(t *testing.T) {
	ran := 0
	run := newIdentityRun(t, nil, func(_ *identityRun, ctx *Context) (any, error) {
		var results []string
		for _, item := range []string{"a", "b", "c"} {
			result, err := Step(ctx, "charge", func(context.Context) (string, error) {
				if ran++; item == "a" {
					return "", errors.New("declined")
				}
				return "charged " + item, nil
			})
			if err != nil {
				result = err.Error()
			}
			results = append(results, result)
		}
		return results, ctx.Sleep(time.Hour, "wait")
	})
	wantEqual(t, "output", run.finish(), any([]any{"declined", "charged b", "charged c"}))
	wantEqual(t, "steps that ran", ran, 3)
}

// A failed step with no later call of its name is tried again, as before.
func TestFailedStepIsTriedAgain(t *testing.T) {
	attempts := 0
	run := newIdentityRun(t, nil, func(_ *identityRun, ctx *Context) (any, error) {
		result, err := Step(ctx, "charge", func(context.Context) (int, error) {
			attempts++
			if attempts == 1 {
				return 0, errors.New("declined")
			}
			return attempts, nil
		})
		if err != nil {
			result = -1
		}
		if err := ctx.Sleep(time.Hour, "wait"); err != nil {
			return nil, err
		}
		return result, nil
	})
	wantEqual(t, "output", run.finish(), any(2))
}

func TestReusedOldAnswerIsLoggedOncePerRun(t *testing.T) {
	var logs strings.Builder
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(previous)
	run := newIdentityRun(t, map[string]string{"step:charge": `"secret-result"`}, func(r *identityRun, ctx *Context) (any, error) {
		for range 3 {
			if _, err := r.step(ctx, "charge", "again"); err != nil {
				return nil, err
			}
		}
		return "done", ctx.Sleep(time.Hour, "wait")
	})
	run.finish()
	if count := strings.Count(logs.String(), "step=charge"); count != 1 {
		t.Fatalf("logged %d times, want once in the run:\n%s", count, logs.String())
	}
	if strings.Contains(logs.String(), "secret-result") {
		t.Fatal("the warning has the step's result")
	}
}

// A replay skips the body of a finished step, so what ran inside it must not
// count toward the steps after it.
func TestStepInsideAFinishedStepIsNotTheNextOne(t *testing.T) {
	for _, tc := range []struct {
		name string
		// pause is where the first invocation ends, and the next one replays.
		pause string
		ran   []string
	}{
		{"replayed before the next one ran", "between", []string{"inside", "deeper", "outside"}},
		{"replayed after it", "after", []string{"inside", "deeper", "outside"}},
		// The interrupted body runs again and finds its own steps.
		{"replayed inside", "inside", []string{"inside", "deeper", "outside"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := newIdentityRun(t, nil, func(r *identityRun, ctx *Context) (any, error) {
				pause := func(at string) error {
					if at != tc.pause {
						return nil
					}
					return ctx.Sleep(time.Hour, "wait")
				}
				inside, err := Step(ctx, "order", func(context.Context) (string, error) {
					first, err := r.step(ctx, "charge", "inside")
					if err != nil {
						return "", err
					}
					second, err := Step(ctx, "nested", func(context.Context) (string, error) { return r.step(ctx, "charge", "deeper") })
					if err != nil {
						return "", err
					}
					return first + " " + second, pause("inside")
				})
				if err != nil {
					return nil, err
				}
				if err := pause("between"); err != nil {
					return nil, err
				}
				outside, err := r.step(ctx, "charge", "outside")
				if err != nil {
					return nil, err
				}
				return []string{inside, outside}, pause("after")
			})
			wantEqual(t, "output", run.finish(), any([]any{"inside deeper", "outside"}))
			wantEqual(t, "steps that ran", run.ran, tc.ran)
		})
	}
}

// Steps of other names that run at the same time stay steps of the workflow.
func TestStepsRunningTogetherAreNotInsideEachOther(t *testing.T) {
	run := newIdentityRun(t, nil, func(_ *identityRun, ctx *Context) (any, error) {
		started, results := make(chan struct{}), make(chan string, 1)
		first, err := Step(ctx, "ship", func(context.Context) (string, error) {
			go func() {
				charged, err := Step(ctx, "charge", func(context.Context) (string, error) { close(started); return "charged", nil })
				results <- fmt.Sprint(charged, err)
			}()
			<-started
			return "shipped", nil
		})
		if err != nil {
			return nil, err
		}
		return []string{first, <-results}, ctx.Sleep(time.Hour, "wait")
	})
	response := run.invoke()
	if response.Status != "suspended" {
		t.Fatalf("response = %+v", response)
	}
	if _, ok := run.saved["step:charge"]; !ok || string(run.saved["step@charge"]) != `"0"` {
		t.Fatalf("saved %v, want charge as a step of the workflow", run.saved)
	}
}

// Names go into the saved keys, so the characters that join a key's parts must
// not let one call pass for another.
func TestNamesThatLookLikeKeysStayApart(t *testing.T) {
	inner := func(r *identityRun, ctx *Context, outer, name, result string) error {
		_, err := Step(ctx, outer, func(context.Context) (string, error) { return r.step(ctx, name, result) })
		return err
	}
	t.Run("a second call and a name with its number", func(t *testing.T) {
		run := newIdentityRun(t, nil, func(r *identityRun, ctx *Context) (any, error) {
			// Each pause replays the run, which skips the bodies already finished.
			for _, call := range [][2]string{{"x", "in x"}, {"x", "in second x"}, {"x#1", "in x#1"}} {
				if err := inner(r, ctx, call[0], "charge", call[1]); err != nil {
					return nil, err
				}
				if err := ctx.Sleep(time.Hour, "wait"); err != nil {
					return nil, err
				}
			}
			return nil, nil
		})
		run.finish()
		wantEqual(t, "steps that ran", run.ran, []string{"in x", "in second x", "in x#1"})
	})
	t.Run("a name that holds a separator", func(t *testing.T) {
		run := newIdentityRun(t, nil, func(r *identityRun, ctx *Context) (any, error) {
			// The workflow's own calls come first, so the ones inside are later ones.
			for _, name := range []string{"b/0:c", "c"} {
				if _, err := r.step(ctx, name, name); err != nil {
					return nil, err
				}
			}
			if err := inner(r, ctx, "a", "b/0:c", "in a"); err != nil {
				return nil, err
			}
			return nil, inner(r, ctx, "a/0:b", "c", "in a/0:b")
		})
		run.finish()
		wantEqual(t, "steps that ran", run.ran, []string{"b/0:c", "c", "in a", "in a/0:b"})
	})
	t.Run("a name that JSON can escape", func(t *testing.T) {
		run := newIdentityRun(t, nil, func(r *identityRun, ctx *Context) (any, error) {
			return Step(ctx, "fetch & parse", func(context.Context) (string, error) {
				inside, err := r.step(ctx, "charge <1>", "charged")
				if err != nil {
					return "", err
				}
				return inside, ctx.Sleep(time.Hour, "wait \u2028")
			})
		})
		run.finish()
		wantEqual(t, "steps that ran", run.ran, []string{"charged"})
	})
	t.Run("pauses", func(t *testing.T) {
		run := newIdentityRun(t, nil, func(_ *identityRun, ctx *Context) (any, error) {
			for _, name := range []string{"wait", "wait", "wait#1"} {
				if err := ctx.Sleep(time.Hour, name); err != nil {
					return nil, err
				}
			}
			return nil, nil
		})
		run.finish()
		wantEqual(t, "timer keys", run.paused, []string{"wait", "wait#1", "wait%231"})
	})
}

// A retry that hasn't finished can still have saved steps inside it. The run
// goes on with that retry, and doesn't go back to the call that failed.
func TestRetryPausedInsideItsStepGoesOn(t *testing.T) {
	for _, tc := range []struct {
		name string
		// failures is how often the outer step fails before it gets further.
		failures int
		inside   func(*identityRun, *Context) error
		ran      []string
	}{
		{"after a step", 1, func(r *identityRun, ctx *Context) error {
			if _, err := r.step(ctx, "charge", "charged"); err != nil {
				return err
			}
			return ctx.Sleep(time.Hour, "wait")
		}, []string{"charged"}},
		{"in a pause alone", 1, func(_ *identityRun, ctx *Context) error {
			return ctx.Sleep(time.Hour, "wait")
		}, nil},
		{"after a step two levels down", 1, func(r *identityRun, ctx *Context) error {
			if _, err := Step(ctx, "nes/ted", func(context.Context) (string, error) { return r.step(ctx, "charge", "charged") }); err != nil {
				return err
			}
			return ctx.Sleep(time.Hour, "wait")
		}, []string{"charged"}},
		{"after a second step of the name", 1, func(r *identityRun, ctx *Context) error {
			for _, result := range []string{"first", "second"} {
				if _, err := r.step(ctx, "charge", result); err != nil {
					return err
				}
			}
			return ctx.Sleep(time.Hour, "wait")
		}, []string{"first", "second"}},
		{"after ten failures", 10, func(r *identityRun, ctx *Context) error {
			if _, err := r.step(ctx, "charge", "charged"); err != nil {
				return err
			}
			return ctx.Sleep(time.Hour, "wait")
		}, []string{"charged"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bodies := 0
			run := newIdentityRun(t, nil, func(r *identityRun, ctx *Context) (any, error) {
				for try := 0; ; try++ {
					result, err := Step(ctx, "ord#er", func(context.Context) (int, error) {
						if bodies++; bodies <= tc.failures {
							return 0, errors.New("busy")
						}
						return try, tc.inside(r, ctx)
					})
					if err == nil || err.Error() != "busy" {
						return result, err
					}
				}
			})
			wantEqual(t, "the try that finished", run.finish(), any(float64(tc.failures)))
			wantEqual(t, "steps that ran", run.ran, tc.ran)
			// The failures, the paused try, and the same try again.
			wantEqual(t, "times the step's function ran", bodies, tc.failures+2)
		})
	}
}

// A step inside call 10 says how far "order" got, and nothing about other names,
// also when a name looks like a position.
func TestStepsInsideACallCountForThatCall(t *testing.T) {
	saved := newSavedSteps(map[string]json.RawMessage{
		"step:charge": json.RawMessage(`1`), "step@charge": json.RawMessage(`"order#10/0"`),
		"step#order#10/1:charge": json.RawMessage(`1`),
		"step:refund#3/0:x":      json.RawMessage(`1`), "step@refund#3/0:x": json.RawMessage(`"0"`),
	})
	for call, want := range map[stepCall]bool{
		{name: "order", number: 9}: true, {name: "order", number: 10}: false,
		{name: "refund"}: false, {name: "charge"}: false,
		{name: "charge", inside: "order#10"}: true, {name: "charge", inside: "order#1"}: false,
	} {
		wantEqual(t, fmt.Sprintf("%+v passed", call), saved.passed(call), want)
	}
}

// Replaying a long retry loop must not go through the whole checkpoint for each
// failure. At this size that would take days, so the test only ends when the
// work grows with the number of failures.
func TestReplayOfManyFailuresStaysCheap(t *testing.T) {
	const failures = 50_000
	values := map[string]json.RawMessage{}
	for i := range failures {
		values[stepCall{name: "charge", number: i, inside: "order"}.laterKey(failedStepPrefix)] = json.RawMessage(`{"message":"busy","errors":[{"type":"x","text":"x"}]}`)
	}
	values[stepCall{name: "charge", number: failures, inside: "order"}.laterKey(laterStepPrefix)] = json.RawMessage(`1`)
	saved := newSavedSteps(values)
	for i := range failures {
		if _, _, failure := saved.result(stepCall{name: "charge", number: i, inside: "order"}); failure == nil {
			t.Fatalf("call %d has no failure", i)
		}
	}
}
