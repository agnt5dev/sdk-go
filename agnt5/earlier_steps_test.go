package agnt5

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// journalRuntime keeps a run's records as the runtime does. A lookup finds what
// the first result under a key, whichever step it is of. A failure that an
// earlier version saved takes the place of a result from since the upgrade, or
// of none.
type journalRuntime struct {
	recordingActivationWriter
	mu       sync.Mutex
	records  []*pb.Record
	finished map[string][]byte                // activation ID to output
	failed   map[string]*pb.ActivationPayload // activation ID to error
	stable   map[string]string                // activation ID to key
	attempts map[string]uint32
	lookups  []string
	// forgot is a runtime that dropped the run from memory. It then has only
	// the last result written under a key, and not when.
	forgot bool
}

func newJournalRuntime(records ...*pb.Record) *journalRuntime {
	return &journalRuntime{records: records, finished: map[string][]byte{}, failed: map[string]*pb.ActivationPayload{}, stable: map[string]string{}, attempts: map[string]uint32{}}
}

func (r *journalRuntime) save(key, eventType string, data []byte) {
	r.records = append(r.records, &pb.Record{StepKey: key, EventType: eventType, Data: data, Offset: uint64(len(r.records) + 1)})
}

func (r *journalRuntime) FindByStepKey(_ context.Context, request *pb.FindByStepKeyRequest) (*pb.FindByStepKeyResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lookups = append(r.lookups, request.GetStepKey())
	if r.forgot {
		for _, record := range slices.Backward(r.records) {
			if record.StepKey == request.GetStepKey() && record.EventType != "checkpoint.failed" {
				return &pb.FindByStepKeyResponse{Found: true, Record: &pb.Record{StepKey: record.StepKey, Data: record.Data}}, nil
			}
		}
		return &pb.FindByStepKeyResponse{}, nil
	}
	// Tries of a step with a retry policy share a key.
	var failure, result *pb.Record
	for _, record := range r.records {
		switch {
		case record.StepKey != request.GetStepKey():
		case record.EventType != checkpointFailed:
			result = cmp.Or(result, record)
		default:
			failure = cmp.Or(failure, record)
		}
	}
	if failure != nil && result.GetEventType() != checkpointCreated {
		result = failure
	}
	return &pb.FindByStepKeyResponse{Found: result != nil, Record: result}, nil
}

func (r *journalRuntime) BeginActivation(ctx context.Context, request *pb.BeginActivationRequest) (*pb.BeginActivationResponse, error) {
	response, err := r.recordingActivationWriter.BeginActivation(ctx, request)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stable[response.ActivationId] = request.GetStableKey()
	if output, ok := r.finished[response.ActivationId]; ok {
		response.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY
		response.ReplayResult = inlineActivationPayload(output)
	}
	if failure, ok := r.failed[response.ActivationId]; ok {
		response.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_UNKNOWN_OUTCOME
		response.UnknownOutcome = &pb.ActivationUnknownOutcomeReceipt{ErrorCode: stepFailedCode, ErrorData: failure}
	}
	if response.Outcome == pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE {
		r.attempts[response.ActivationId]++
		response.Attempt = r.attempts[response.ActivationId]
	}
	return response, err
}

func (r *journalRuntime) FailActivation(ctx context.Context, request *pb.FailActivationRequest) (*pb.FailActivationResponse, error) {
	r.mu.Lock()
	r.failed[request.GetActivationId()] = request.GetErrorData()
	r.mu.Unlock()
	return r.recordingActivationWriter.FailActivation(ctx, request)
}

func (r *journalRuntime) CompleteActivation(ctx context.Context, request *pb.CompleteActivationRequest) (*pb.CompleteActivationResponse, error) {
	r.mu.Lock()
	output := request.GetOutput().GetInlineData()
	r.finished[request.GetActivationId()] = output
	r.save(r.stable[request.GetActivationId()], "workflow.step.completed", output)
	r.mu.Unlock()
	return r.recordingActivationWriter.CompleteActivation(ctx, request)
}

// call is a step a workflow makes, with the steps made inside it.
type call struct {
	name, key string
	inside    []call
	// failures is how often the step fails, after some of what is inside it,
	// before it succeeds. The workflow, or the step around it, calls it again until then,
	// or goes on without it.
	failures int
	goesOn   bool
}

// earlierRun runs calls as a version without durable steps does.
type earlierRun struct {
	runtime *journalRuntime
	counts  map[string]int
	// left is how many more things happen before the worker is killed.
	left     int
	failed   map[string]int
	finished map[string]int
	// reached is how many of a step's inside calls a try that fails makes. It
	// makes them all if this is nil.
	reached func(calls int) int
}

type killed struct{}

func (r *earlierRun) tick() {
	if r.left--; r.left < 0 {
		panic(killed{})
	}
}

func (r *earlierRun) calls(path string, calls []call) {
	for i, c := range calls {
		at := fmt.Sprintf("%s/%s@%d", path, c.name, i)
		for !r.call(at, c) && !c.goesOn {
		}
	}
}

func (r *earlierRun) call(at string, c call) bool {
	key := c.key
	if key == "" {
		key = fmt.Sprint(r.counts[c.name])
		r.counts[c.name]++
	}
	key = "step:" + c.name + ":" + key
	r.tick()
	if r.failed[at] < c.failures && r.reached != nil {
		c.inside = c.inside[:r.reached(len(c.inside))]
	}
	r.calls(at, c.inside)
	if r.failed[at] < c.failures {
		r.failed[at]++
		r.runtime.save(key, "checkpoint.failed", []byte(`{"error_message":"not yet","error_type":"*errors.errorString"}`))
		r.tick()
		return false
	}
	r.finished[at]++
	output, _ := json.Marshal(at)
	r.runtime.save(key, "checkpoint.created", output)
	r.tick()
	return true
}

func (r *earlierRun) until(left int, calls []call) (died bool) {
	r.left = left
	defer func() {
		if recovered := recover(); recovered != nil {
			if _, died = recovered.(killed); !died {
				panic(recovered)
			}
		}
	}()
	r.calls("", calls)
	return false
}

// upgradedRun runs the same calls with this version.
type upgradedRun struct {
	failed, finished map[string]int
	ran              []string
	wrong            []string
	left             int
	reached          func(calls int) int
}

func (r *upgradedRun) calls(ctx *Context, path string, calls []call) error {
	for i, c := range calls {
		at := fmt.Sprintf("%s/%s@%d", path, c.name, i)
		for {
			got, err := r.call(ctx, at, c)
			if err != nil && strings.Contains(err.Error(), "not yet") {
				if c.goesOn {
					break
				}
				continue
			}
			if err != nil {
				return err
			}
			if got != at {
				r.wrong = append(r.wrong, fmt.Sprintf("%s got the result of %s", at, got))
			}
			break
		}
	}
	return nil
}

func (r *upgradedRun) call(ctx *Context, at string, c call) (string, error) {
	ran := false
	body := func(ctx *Context) (string, error) {
		ran = true
		if r.failed[at] < c.failures && r.reached != nil {
			c.inside = c.inside[:r.reached(len(c.inside))]
		}
		if err := r.calls(ctx, at, c.inside); err != nil {
			return "", err
		}
		if r.failed[at] < c.failures {
			r.failed[at]++
			return "", errors.New("not yet")
		}
		if r.finished[at] > 0 {
			r.wrong = append(r.wrong, at+" ran again")
		}
		r.ran = append(r.ran, at)
		if r.left--; r.left < 0 {
			panic(killed{})
		}
		return at, nil
	}
	var got string
	var err error
	if c.key != "" {
		got, err = StepWithKey(ctx, c.name, c.key, body)
	} else {
		got, err = Step(ctx, c.name, body)
	}
	if !ran && err == nil {
		r.finished[at]--
	}
	return got, err
}

func (r *upgradedRun) run(runtime *journalRuntime, left int, calls []call) (err error, died bool) {
	r.left = left
	defer func() {
		if recovered := recover(); recovered != nil {
			if _, died = recovered.(killed); !died {
				panic(recovered)
			}
		}
	}()
	return r.calls(continuedRun(runtime), "", calls), false
}

// continuedRun is an attempt, on this version, of a run that may have begun on
// one without durable steps.
func continuedRun(runtime stepCheckpointWriter) *Context {
	metadata := newActivationTestContext(nil).invocation.Metadata
	return newContext(context.Background(), Invocation{
		ID: "invocation-1", RunID: "run-1", ComponentName: "workflow", ComponentType: ComponentTypeWorkflow,
		LeaseID: "lease-1", Attempt: 1, Metadata: metadata, mayHaveCheckpoints: true,
	}, runtime, "project-1")
}

func step(name string, inside ...call) call       { return call{name: name, inside: inside} }
func keyed(name, key string, inside ...call) call { return call{name: name, key: key, inside: inside} }
func flaky(failures int, name string, in ...call) call {
	return call{name: name, inside: in, failures: failures}
}

// lost fails, and the workflow goes on without it.
func lost(name string) call { return call{name: name, failures: 1, goesOn: true} }

func TestRunBegunWithoutDurableStepsKeepsNestedResults(t *testing.T) {
	for _, tc := range []struct {
		name  string
		calls []call
		// after is how many things happened before the worker was killed:
		// each step begins, and later its result is saved.
		after   int
		ran     []string
		stopped string // the step the run stops at
	}{
		{"one step inside another", []call{step("hold", step("inside"))}, 2, []string{"/hold@0"}, ""},
		{"a loop inside a step", []call{step("hold", step("x"), step("x"), step("x"))}, 5, []string{"/hold@0/x@2", "/hold@0"}, ""},
		{"two levels", []call{step("hold", step("mid", step("x")), step("y"))}, 6, []string{"/hold@0"}, ""},
		{"a step inside one of its own name", []call{step("x", step("x"), step("x"))}, 4, []string{"/x@0"}, ""},
		{"an explicit key", []call{step("hold", keyed("x", "a"), keyed("x", "b"))}, 4, []string{"/hold@0"}, ""},
		{"an explicit key after a finished step", []call{step("one", keyed("x", "a")), step("two", keyed("x", "b"))}, 6, []string{"/two@1"}, ""},
		{"other names after a finished step", []call{step("one", step("x")), step("two", step("y"))}, 6, []string{"/two@1"}, ""},
		{"a finished step holds one of the name", []call{step("one", step("x")), step("two", step("x"))}, 6, nil, "x"},
		{"a finished inner step holds one of the name", []call{step("hold", step("mid", step("x")), step("x"))}, 6, nil, "x"},
		{"the second step was never reached", []call{step("one", step("x")), step("two", step("x"))}, 4, nil, "x"},
		{"a step outside after one inside", []call{step("one", step("x")), step("x"), step("end")}, 6, nil, "x"},
		{"a step outside, and the one inside wasn't skipped", []call{step("one", step("x")), step("x")}, 2, []string{"/one@0", "/x@1"}, ""},
		{"a failed step is not repeated once a later one finished", []call{flaky(1, "x"), step("y")}, 4, []string{"/y@1"}, ""},
		{"the outer step failed and was called again", []call{flaky(1, "hold", step("x")), step("y")}, 6, []string{"/hold@0", "/y@1"}, ""},
		{"and another step has the name of the one inside", []call{flaky(1, "hold", step("x")), step("x")}, 6, []string{"/hold@0"}, "x"},
		{
			"a step inside one that failed more than once",
			[]call{step("one", lost("y")), step("hold", flaky(2, "y", step("x")), step("x"))},
			15, nil, "y",
		},
		{"a step with nothing inside failed, and works now", []call{lost("a"), step("hold", step("x"))}, 4, []string{"/a@0", "/hold@1"}, ""},
		{"nothing inside", []call{step("a"), step("x"), step("x"), step("b")}, 6, []string{"/b@3"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime := newJournalRuntime()
			before := &earlierRun{runtime: runtime, counts: map[string]int{}, failed: map[string]int{}, finished: map[string]int{}}
			before.until(tc.after, tc.calls)
			after := &upgradedRun{failed: before.failed, finished: before.finished, left: 1000}

			err, _ := after.run(runtime, 1000, tc.calls)

			if len(after.wrong) > 0 {
				t.Fatalf("%v", after.wrong)
			}
			if tc.stopped == "" && err != nil || tc.stopped != "" &&
				(!errors.Is(err, ErrNondeterministicReplay) || !strings.Contains(err.Error(), fmt.Sprintf("%q", tc.stopped))) {
				t.Fatalf("error = %v, want a stop at %q", err, tc.stopped)
			}
			if !slices.Equal(after.ran, tc.ran) {
				t.Fatalf("ran %v, want %v", after.ran, tc.ran)
			}
		})
	}
}

// Every try of a step with a retry policy has the same key, so the result can
// come after a failure under it.
func TestAStepThatFinishedAfterARetryKeepsItsResult(t *testing.T) {
	runtime := newJournalRuntime()
	runtime.save("step:x:0", checkpointFailed, []byte(`{"error_message":"not yet"}`))
	runtime.save("step:x:0", checkpointCreated, []byte(`"saved"`))

	got, err := Step(continuedRun(runtime), "x", func(*Context) (string, error) {
		return "again", nil
	})

	if got != "saved" || err != nil {
		t.Fatalf("Step = %q, %v, want the saved result", got, err)
	}
}

// Whatever the steps and wherever the worker was killed, before the upgrade and
// once after it, no finished step runs again and none gets another's result.
// A run stops only when it used one name in a step and again elsewhere, or
// called a failed step again: not with no steps inside others, nor with a name
// of its own for each step, nor when it began on this version.
func TestNoFinishedStepIsRepeatedAfterTheUpgrade(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	named := 0
	var generate func(depth, number int, names []string, fail bool) []call
	generate = func(depth, number int, names []string, fail bool) []call {
		var calls []call
		for range number {
			named++
			c := call{name: fmt.Sprint("step-", named)}
			if len(names) > 0 {
				c.name = names[random.IntN(len(names))]
			}
			if random.IntN(6) == 0 {
				c.key = fmt.Sprintf("key-%d", random.Int64())
			} else if fail && random.IntN(4) == 0 {
				c.failures, c.goesOn = 1+random.IntN(2), random.IntN(2) == 0
			}
			if depth > 0 && random.IntN(2) == 0 {
				c.inside = generate(depth-1, 1+random.IntN(3), names, fail)
			}
			calls = append(calls, c)
		}
		return calls
	}
	shared := []string{"x", "y", "z", "w"}
	for _, tc := range []struct {
		name     string
		depth    int
		names    []string
		fail     bool
		new      bool // the run began on this version
		forgot   bool
		mayStop  bool
		programs int
	}{
		{name: "steps inside others", depth: 2, names: shared, fail: true, mayStop: true, programs: 100},
		{name: "a name for each step", depth: 2, programs: 60},
		{name: "nothing inside", names: shared, fail: true, programs: 100},
		{name: "begun on this version", depth: 2, names: shared, fail: true, new: true, programs: 300},
		// It doesn't have the failures then, nor the order.
		{name: "the runtime dropped the run from memory", depth: 2, names: shared, forgot: true, mayStop: true, programs: 60},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runs, stops := 0, 0
			for range tc.programs {
				calls := generate(tc.depth, 1+random.IntN(4), tc.names, tc.fail)
				for left := 0; ; left++ {
					runtime := newJournalRuntime()
					before := &earlierRun{runtime: runtime, counts: map[string]int{}, failed: map[string]int{}, finished: map[string]int{}}
					before.reached = func(calls int) int { return random.IntN(calls + 1) }
					if tc.new {
						left = max(left, 6)
					} else if !before.until(left, calls) {
						break
					}
					runtime.forgot = tc.forgot
					after := &upgradedRun{failed: before.failed, finished: before.finished, reached: before.reached}
					// The upgraded worker is killed as well, and another takes over.
					err, died := after.run(runtime, random.IntN(6), calls)
					if died {
						err, _ = after.run(runtime, 1000, calls)
					}
					runs++
					if len(after.wrong) > 0 {
						t.Fatalf("%+v killed after %d: %v\nsaved %v", calls, left, after.wrong, runtime.records)
					}
					if err != nil {
						stops++
						if !errors.Is(err, ErrNondeterministicReplay) || !tc.mayStop {
							t.Fatalf("%+v killed after %d: %v\nsaved %v", calls, left, err, runtime.records)
						}
					}
					if left == 6 && tc.new {
						break
					}
				}
			}
			t.Logf("%d runs, %d stopped", runs, stops)
		})
	}
}

// The first try of a step stopped after one step inside it. The next one gets
// further, so what comes after it counts one more than the run did.
func TestAFailedStepThatGetsFurtherShiftsTheRest(t *testing.T) {
	calls := []call{{name: "one", inside: []call{step("x"), step("x")}, failures: 2, goesOn: true}, step("x", step("x"))}
	runtime := newJournalRuntime()
	before := &earlierRun{runtime: runtime, counts: map[string]int{}, failed: map[string]int{}, finished: map[string]int{}}
	before.reached = func(int) int { return 1 }
	before.until(6, calls)
	after := &upgradedRun{failed: before.failed, finished: before.finished}

	err, _ := after.run(runtime, 1000, calls)

	if !errors.Is(err, ErrNondeterministicReplay) || len(after.wrong) > 0 {
		t.Fatalf("error = %v, wrong = %v, want a stop", err, after.wrong)
	}
}

// Steps that run at the same time are numbered in the order they come, which
// can be another one after a restart.
func TestStepsInsideParallelStepsDontSwapResults(t *testing.T) {
	for _, tc := range []struct {
		name string
		// saved are keys and results, in the order they were saved.
		saved   []string
		inside  func(ctx *Context, name string) (string, error)
		stopped bool
	}{
		{"both inner steps finished", []string{"step:x:0", "a", "step:x:1", "b"}, func(ctx *Context, name string) (string, error) {
			return Step(ctx, "x", func(*Context) (string, error) { return name + " again", nil })
		}, true},
		{"the first was still running", []string{"step:x:1", "b"}, func(ctx *Context, name string) (string, error) {
			return Step(ctx, "x", func(*Context) (string, error) { return name + " again", nil })
		}, true},
		{"none finished", nil, func(ctx *Context, name string) (string, error) {
			return Step(ctx, "x", func(*Context) (string, error) { return name, nil })
		}, false},
		{"keys of their own", []string{"step:x:a", "a", "step:x:b", "b"}, func(ctx *Context, name string) (string, error) {
			return StepWithKey(ctx, "x", name, func(*Context) (string, error) { return name + " again", nil })
		}, false},
		{"keys of their own, and one finished", []string{"step:x:a", "a", "step:x:b", "b", "step:b:0", "b"}, func(ctx *Context, name string) (string, error) {
			return StepWithKey(ctx, "x", name, func(*Context) (string, error) { return name + " again", nil })
		}, false},
		{"nothing inside", []string{"step:b:0", "b", "step:a:0", "a"}, nil, false},
		{"nothing inside, and one fails now", []string{"step:a:0", "a"}, func(_ *Context, name string) (string, error) {
			return "", errors.New("not yet")
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime := newJournalRuntime()
			for i := 0; i < len(tc.saved); i += 2 {
				runtime.save(tc.saved[i], checkpointCreated, []byte(fmt.Sprintf("%q", tc.saved[i+1])))
			}
			ctx := continuedRun(runtime)
			branch := func(name string) (err error) {
				done := make(chan struct{})
				go func() {
					defer close(done)
					var got string
					got, err = Step(ctx, name, func(ctx *Context) (string, error) { return tc.inside(ctx, name) })
					if err == nil && got != name {
						t.Errorf("%s got %q", name, got)
					}
				}()
				<-done
				if err != nil && err.Error() == "not yet" {
					return nil
				}
				return err
			}
			// Before the upgrade, a came first.
			err := errors.Join(branch("b"), branch("a"))
			if stopped := errors.Is(err, ErrNondeterministicReplay); stopped != tc.stopped || !stopped && err != nil {
				t.Fatalf("error = %v, want stopped = %t", err, tc.stopped)
			}
		})
	}
}

// An agent's tool and a child agent can hold steps too, and finish after the
// upgrade.
func TestAStepInsideAFinishedToolKeepsItsResult(t *testing.T) {
	x := func(ctx *Context, which string) (string, error) {
		return Step(ctx, "x", func(*Context) (string, error) { return which, nil })
	}
	for name, holds := range map[string]func(*Context) error{
		"tool": func(ctx *Context) error {
			tool := Tool{Name: "look", Handler: func(ctx context.Context, _ map[string]any) (any, error) { return x(ctx.(*Context), "again") }}
			_, err := invokeAgentTool(ctx, tool, "call-1", nil)
			return err
		},
		"child agent": func(ctx *Context) error {
			child, err := NewAgent("child", WithAgentModel(modelFunc(func(ctx context.Context) (GenerateResponse, error) {
				_, err := x(ctx.(*Context), "again")
				return GenerateResponse{Content: "done"}, err
			})))
			if err != nil {
				return err
			}
			_, err = runDelegatedChild(ctx, child, AgentInput{Message: "go"}, ChildJoinPolicyRequired)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			runtime := newJournalRuntime()
			runtime.save("step:x:0", checkpointCreated, []byte(`"inside"`))
			if err := holds(continuedRun(runtime)); err != nil {
				t.Fatal(err)
			}
			next := continuedRun(runtime)
			if err := holds(next); err != nil {
				t.Fatal(err)
			}
			if got, err := x(next, "outside"); !errors.Is(err, ErrNondeterministicReplay) {
				t.Fatalf("result = %q, error = %v, want a stop", got, err)
			}
		})
	}
}

type modelFunc func(context.Context) (GenerateResponse, error)

func (f modelFunc) Generate(ctx context.Context, _ GenerateRequest) (GenerateResponse, error) {
	return f(ctx)
}

// The version before gave an unnamed pause the next number of the steps named
// "sleep".
func TestAStepNamedSleepKeepsItsResultAfterAPause(t *testing.T) {
	runtime := newJournalRuntime()
	runtime.save("step:sleep:1", checkpointCreated, []byte(`"before"`))
	ctx := continuedRun(runtime)
	got, err := Step(ctx, "hold", func(ctx *Context) (string, error) {
		ctx.nextCount(parentActivationID(ctx), stepSleepNamespace)
		return Step(ctx, "sleep", func(*Context) (string, error) { return "again", nil })
	})
	if err != nil || got != "before" {
		t.Fatalf("result = %q, error = %v", got, err)
	}
}

// An older worker can take the run back for a while, as in a rolling deploy.
func TestResultsSavedByAnOlderWorkerInBetweenAreKept(t *testing.T) {
	runtime := newJournalRuntime()
	workflow := func(ctx *Context, names ...string) (ran []string, err error) {
		for _, name := range names {
			if _, err = Step(ctx, name, func(*Context) (string, error) { ran = append(ran, name); return name, nil }); err != nil {
				return ran, err
			}
		}
		return ran, nil
	}
	if _, err := workflow(continuedRun(runtime), "a"); err != nil {
		t.Fatal(err)
	}
	runtime.save("step:b:0", checkpointCreated, []byte(`"b"`))
	ran, err := workflow(continuedRun(runtime), "a", "b", "c")
	if err != nil || !slices.Equal(ran, []string{"c"}) {
		t.Fatalf("ran %v, error = %v", ran, err)
	}
}

func TestARunSaysThatItBeganWithDurableSteps(t *testing.T) {
	pauses := map[string]func(ctx *Context) error{
		"a question": func(ctx *Context) error {
			_, err := ctx.AskUser(UserInputRequest{Prompt: "go on?"})
			return err
		},
		"a sleep": func(ctx *Context) error { return ctx.Sleep(time.Hour) },
	}
	for name, pause := range pauses {
		for _, tc := range []struct {
			name    string
			resumed func(*Invocation)
			lookups bool
		}{
			{"resumed", func(*Invocation) {}, false},
			{"crashed after that", func(inv *Invocation) { inv.Attempt = 1 }, true},
			{"paused by an earlier version since", func(inv *Invocation) {
				inv.Metadata["user_response"], inv.Metadata["pause_index"], inv.Metadata["step_events"] = "yes", "0", `{"0":"yes"}`
			}, true},
		} {
			t.Run(name+" "+tc.name, func(t *testing.T) {
				runtime := newJournalRuntime()
				worker := NewWorker("svc", WithProjectID("project-1"), WithDeploymentID("local"))
				worker.checkpointWriter = runtime
				if err := worker.applyProtocolNegotiation(durableRuntime, nil); err != nil {
					t.Fatal(err)
				}
				if err := RegisterWorkflow(worker, "workflow", func(ctx *Context, _ map[string]any) (string, error) {
					hold := func(ctx *Context) (string, error) {
						return Step(ctx, "x", func(*Context) (string, error) { return "x", nil })
					}
					if _, err := Step(ctx, "one", hold); err != nil {
						return "", err
					}
					if _, continued := ctx.invocation.Metadata["resumed"]; !continued {
						return "", pause(ctx)
					}
					return Step(ctx, "two", hold)
				}); err != nil {
					t.Fatal(err)
				}
				_, err := worker.invoke(shortly(t), workflowInvocation())
				inv := workflowInvocation()
				var asked *WaitingForUserInputError
				var slept *durableSleepSuspensionError
				switch {
				case errors.As(err, &asked):
					maps.Copy(inv.Metadata, asked.pause)
					inv.Metadata["user_response"] = "yes"
				case errors.As(err, &slept):
					inv.Metadata["timer_key"] = slept.suspension.GetTimerKey()
					inv.Metadata["continuation_b64"] = base64.RawURLEncoding.EncodeToString(slept.suspension.GetContinuation())
				default:
					t.Fatalf("error = %v, want a pause", err)
				}
				inv.Metadata["resumed"] = "true"
				tc.resumed(&inv)
				if len(runtime.lookups) > 0 {
					t.Fatalf("the first attempt looked up %v", runtime.lookups)
				}

				if _, err := worker.invoke(shortly(t), inv); err != nil {
					t.Fatal(err)
				}
				if looked := len(runtime.lookups) > 0; looked != tc.lookups {
					t.Fatalf("looked up %v, want lookups = %t", runtime.lookups, tc.lookups)
				}
			})
		}
	}
}
