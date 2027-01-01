package agnt5

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// questionRun drives one run through its questions. A person answers each one
// with "re: " and its prompt, so an answer shows which question it was for.
type questionRun struct {
	*pausingRun
	asked   []string
	numbers []string
}

func newQuestionRun() *questionRun { return &questionRun{pausingRun: newPausingRun()} }

func (r *questionRun) ask(ctx *Context, prompt string) error {
	answer, err := ctx.AskUser(UserInputRequest{Prompt: prompt})
	// A resumed run gets the answer again.
	if line := prompt + ": " + answer; err == nil && !slices.Contains(r.log, line) {
		r.log = append(r.log, line)
	}
	return err
}

// asking is a step that asks the prompts one after the other.
func (r *questionRun) asking(ctx *Context, name string, prompts ...string) error {
	_, err := Step(ctx, name, func(ctx *Context) (string, error) {
		for _, prompt := range prompts {
			if err := r.ask(ctx, prompt); err != nil {
				return "", fmt.Errorf("in %s: %w", name, err)
			}
		}
		return name, nil
	})
	return err
}

// dispatch runs the workflow until it ends or pauses, and answers a question.
// The answer comes with the metadata of the pause, as the gateway sends it.
func (r *questionRun) dispatch(t *testing.T, workflow func(*Context) error) (paused bool, err error) {
	t.Helper()
	paused, err = r.pausingRun.dispatch(t, workflow)
	var waiting *WaitingForUserInputError
	if paused || !errors.As(err, &waiting) {
		return paused, err
	}
	r.asked, r.numbers = append(r.asked, waiting.Request.Prompt), append(r.numbers, waiting.pause["pause_index"])
	r.metadata = maps.Clone(waiting.pause)
	r.metadata["user_response"] = "re: " + waiting.Request.Prompt
	return true, nil
}

func (r *questionRun) finish(t *testing.T, workflow func(*Context) error) error {
	t.Helper()
	for range 20 {
		if paused, err := r.dispatch(t, workflow); !paused {
			return err
		}
	}
	t.Fatalf("the run never ended: %v", r.log)
	return nil
}

func (r *questionRun) wantAsked(t *testing.T, prompts ...string) {
	t.Helper()
	if !slices.Equal(r.asked, prompts) {
		t.Fatalf("the run asked %q, want %q", r.asked, prompts)
	}
}

func (r *questionRun) wantOwnAnswers(t *testing.T) {
	t.Helper()
	for _, line := range r.log {
		if prompt, answer, _ := strings.Cut(line, ": "); answer != "re: "+prompt && !strings.HasPrefix(line, "wait ") {
			t.Fatalf("a question got another one's answer: %q", r.log)
		}
	}
}

func TestAQuestionInsideAStepDoesNotShiftTheWorkflows(t *testing.T) {
	for name, unhashed := range map[string]bool{"configured hash": false, "derived hash": true} {
		t.Run(name, func(t *testing.T) {
			run := newQuestionRun()
			run.unhashed = unhashed
			err := run.finish(t, func(ctx *Context) error {
				if err := run.asking(ctx, "outer", "a", "b"); err != nil {
					return err
				}
				if err := run.ask(ctx, "c"); err != nil {
					return err
				}
				if err := ctx.Sleep(time.Second); err != nil {
					return err
				}
				if err := run.asking(ctx, "outer", "d"); err != nil {
					return err
				}
				return run.ask(ctx, "e")
			})
			if err != nil {
				t.Fatal(err)
			}
			run.wantAsked(t, "a", "b", "c", "d", "e")
			run.wantOwnAnswers(t)
			// The gateway finds the question an answer is for by its number.
			if want := []string{"0", "1", "2", "3", "4"}; !slices.Equal(run.numbers, want) {
				t.Fatalf("numbers = %q, want %q", run.numbers, want)
			}
		})
	}
}

func TestQuestionsAskedInOneAttemptHaveTheirOwnNumbers(t *testing.T) {
	ctx := newContext(context.Background(), Invocation{RunID: "run-1", ComponentType: ComponentTypeWorkflow}, nil, "")
	var numbers []string
	for _, prompt := range []string{"a", "b"} {
		_, err := ctx.AskUser(UserInputRequest{Prompt: prompt})
		var waiting *WaitingForUserInputError
		if !errors.As(err, &waiting) {
			t.Fatal(err)
		}
		numbers = append(numbers, waiting.pause["pause_index"])
	}
	if !slices.Equal(numbers, []string{"0", "1"}) {
		t.Fatalf("numbers = %q, want 0 and 1", numbers)
	}
}

// Runs that began on a version which numbered questions across the whole run,
// and kept an answer by that number alone.
func TestARunAskedByAnEarlierVersion(t *testing.T) {
	const (
		completed = pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED
		ready     = pb.ActivationStatus_ACTIVATION_STATUS_RETRY_READY
		workflow  = "workflow-1"
	)
	outer := activationID("project-1", "run-1", "", pb.ActivationKind_ACTIVATION_KIND_STEP, "step:outer:0")
	// answered is the resume after an answer to the question of that number,
	// asked in the place parent names.
	answered := func(number, parent, earlier string) map[string]string {
		return map[string]string{
			"pause_reason": "user_input_required", "pause_index": number, "user_response": "old",
			"step_parent_correlation_id": parent, "workflow_correlation_id": workflow, "step_events": earlier,
		}
	}
	for name, test := range map[string]struct {
		metadata map[string]string
		outer    pb.ActivationStatus
		attempts uint32
		unhashed bool
		log      []string
		stops    bool
	}{
		"keeps its answer":                                {answered("0", workflow, ""), completed, 1, false, []string{"x: old", "y: re: y"}, false},
		"keeps all its answers":                           {answered("1", workflow, `{"0":"first"}`), completed, 1, false, []string{"x: first", "y: old"}, false},
		"keeps an agent's":                                {answered("0", "iteration-1", ""), completed, 1, false, []string{"x: old", "y: re: y"}, false},
		"keeps one after a step that ran twice":           {answered("0", workflow, ""), completed, 2, false, []string{"x: old", "y: re: y"}, false},
		"keeps the answer of a step that goes on":         {answered("0", outer, ""), ready, 1, false, []string{"a: old", "x: re: x", "y: re: y"}, false},
		"asks after a step that asked":                    {answered("0", outer, ""), completed, 2, false, []string{"x: re: x", "y: re: y"}, false},
		"stops when a finished step may have asked":       {answered("1", workflow, `{"0":"first"}`), completed, 2, false, nil, true},
		"stops when it can't tell who asked":              {answered("0", "iteration-1", ""), completed, 2, false, nil, true},
		"stops when a step has the later answer":          {answered("1", outer, `{"0":"first"}`), completed, 2, false, nil, true},
		"stops when an earlier answer is missing":         {answered("1", workflow, ""), completed, 1, false, nil, true},
		"stops at a question that isn't the one answered": {answered("1", outer, `{"0":"first"}`), ready, 1, false, []string{"a: first"}, true},
		"stops without a hash":                            {answered("0", workflow, ""), completed, 1, true, nil, true},
	} {
		t.Run(name, func(t *testing.T) {
			run := newQuestionRun()
			run.metadata, run.unhashed = test.metadata, test.unhashed
			run.runtime.before("", "step:outer:0", pb.ActivationKind_ACTIVATION_KIND_STEP, test.outer, `"outer"`)
			run.runtime.attempts[outer] = test.attempts
			err := run.finish(t, func(ctx *Context) error {
				if err := run.asking(ctx, "outer", "a"); err != nil {
					return err
				}
				if err := run.ask(ctx, "x"); err != nil {
					return err
				}
				return run.ask(ctx, "y")
			})
			if test.stops {
				if !errors.Is(err, ErrNondeterministicReplay) || !strings.Contains(err.Error(), "earlier version") {
					t.Fatalf("error = %v, want ErrNondeterministicReplay with what to do", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			run.want(t, test.log...)
		})
	}
}

// Hosted workers can't reach ReadByRunID, so a call to it passes against a
// local runtime and fails the run once the worker is deployed.
func TestTheSDKNeverReadsARunsJournal(t *testing.T) {
	files := 0
	err := filepath.WalkDir("..", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && (entry.Name() == "pb" || strings.HasPrefix(entry.Name(), ".") && entry.Name() != "..") {
			return filepath.SkipDir
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		files++
		ast.Inspect(file, func(node ast.Node) bool {
			if selector, ok := node.(*ast.SelectorExpr); ok && selector.Sel.Name == "ReadByRunID" {
				t.Errorf("%s uses ReadByRunID", path)
			}
			return true
		})
		return nil
	})
	if err != nil || files < 50 {
		t.Fatalf("read %d files: %v", files, err)
	}
}

// The promise is about steps the runtime records, so a worker that turned those
// off doesn't make it.
func TestAWorkerWithoutDurableStepsDoesntDeclareScopedQuestions(t *testing.T) {
	worker := NewWorker("svc", WithDurableActivationMode(DurableActivationDisabled))
	supported, required := worker.protocolRegistrationCapabilities()
	if slices.Contains(append(supported, required...), "step_scoped_questions_v1") {
		t.Fatalf("supported = %v, required = %v", supported, required)
	}
}

// step_scoped_questions_v1 also promises that a wait for a signal inside a step
// can't take another's signal. A worker has no such wait. Whoever adds one has
// to number it within its step, as a question is, and then change this test.
func TestWorkersHaveNoWaitForASignal(t *testing.T) {
	paths, err := filepath.Glob("*.go")
	if err != nil || len(paths) < 50 {
		t.Fatalf("found %d files: %v", len(paths), err)
	}
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, declaration := range file.Decls {
			function, ok := declaration.(*ast.FuncDecl)
			if ok && function.Name.IsExported() && strings.Contains(strings.ToLower(function.Name.Name), "signal") {
				t.Errorf("%s has %s", path, function.Name.Name)
			}
		}
	}
}

// Without durable steps, recording that the step stopped takes the events of
// its question, the pause among them.
func TestAQuestionInsideAStepKeepsItsNumberWithoutDurableSteps(t *testing.T) {
	runWithoutDurableSteps(t, []string{"a", "b"}, func(ctx *Context) (string, error) {
		inside, err := Step(ctx, "outer", func(ctx *Context) (string, error) {
			return ctx.AskUser(UserInputRequest{Prompt: "a"})
		})
		if err != nil {
			return "", err
		}
		own, err := ctx.AskUser(UserInputRequest{Prompt: "b"})
		return inside + ", " + own, err
	})
}

// The two steps that ask have the same text when their keys are joined, and a
// key can come from a caller.
func TestAStepsKeyCantNameAnotherStepsQuestion(t *testing.T) {
	asking := func(prompt string) func(*Context) (string, error) {
		return func(ctx *Context) (string, error) { return ctx.AskUser(UserInputRequest{Prompt: prompt}) }
	}
	runWithoutDurableSteps(t, []string{"a", "b", "c"}, func(ctx *Context) (string, error) {
		inside, err := StepWithKey(ctx, "task", "outer", func(ctx *Context) (string, error) {
			return StepWithKey(ctx, "approve", "item", asking("a"))
		})
		if err != nil {
			return "", err
		}
		own, err := ctx.AskUser(UserInputRequest{Prompt: "b"})
		if err != nil {
			return "", err
		}
		other, err := StepWithKey(ctx, "task", "outer/step:approve:item", asking("c"))
		return inside + ", " + own + ", " + other, err
	})
}

// runWithoutDurableSteps answers each question until the workflow ends, and
// checks that each was asked once and got its own answer.
func runWithoutDurableSteps(t *testing.T, prompts []string, workflow func(*Context) (string, error)) {
	t.Helper()
	metadata, asked := map[string]string{}, []string{}
	for range len(prompts) + 3 {
		ctx := newContext(context.Background(), Invocation{RunID: "run-1", ComponentType: ComponentTypeWorkflow, Metadata: metadata},
			&recordingCheckpointWriter{}, "project-1")
		out, err := workflow(ctx)
		if err == nil {
			if want := "re: " + strings.Join(prompts, ", re: "); out != want {
				t.Fatalf("answers = %q, want %q", out, want)
			}
			if !slices.Equal(asked, prompts) {
				t.Fatalf("asked %q, want each question once", asked)
			}
			return
		}
		response := dispatchPausedResponse(&pb.DispatchComponentRequest{Metadata: metadata}, InvocationResult{}, err)
		metadata = response.GetMetadata()
		if want := fmt.Sprint(len(asked)); metadata["pause_index"] != want {
			t.Fatalf("pause_index = %q, want %q", metadata["pause_index"], want)
		}
		var waiting *WaitingForUserInputError
		if !errors.As(err, &waiting) {
			t.Fatal(err)
		}
		asked = append(asked, waiting.Request.Prompt)
		metadata["user_response"] = "re: " + waiting.Request.Prompt
	}
	t.Fatalf("the run never ended: %q", asked)
}
