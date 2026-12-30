package agnt5

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// Only the steps and pauses inside a step with retries are numbered per try. A
// run with none has the keys and the saved data that it had before. Only a pause
// after a question in a step says that this version made it.
func TestARunWithoutStepsInsideARetriedOneKeepsItsKeys(t *testing.T) {
	run := newPausingRun()
	tries := 0
	step := func(ctx *Context, name string) error {
		_, err := Step(ctx, name, func(*Context) (string, error) { return name, nil })
		return err
	}
	retried, err := NewStep("retried", func(ctx *Context, _ string) (string, error) {
		_, err := StepWithKey(ctx, "load", "mine", func(*Context) (string, error) { return "", nil })
		if tries++; tries == 1 {
			err = errors.New("card network down")
		}
		return "", err
	}, StepConfig{MaxAttempts: 3})
	if err != nil {
		t.Fatal(err)
	}
	workflow := func(ctx *Context) error {
		_, failure := Step(ctx, "plain", func(ctx *Context) (string, error) {
			if err := errors.Join(step(ctx, "load"), step(ctx, "load")); err != nil {
				return "", err
			}
			if err := ctx.Sleep(time.Second); err != nil {
				return "", err
			}
			if _, err := ctx.AskUser(UserInputRequest{Prompt: "In the step?"}); err != nil {
				return "", err
			}
			_, err := Step(ctx, "refused", func(*Context) (string, error) { return "", errors.New("refused") })
			return "", err
		})
		var suspended *durableSleepSuspensionError
		if errors.As(failure, &suspended) || IsWaitingForUserInput(failure) {
			return failure
		}
		if _, err := retried.Execute(ctx, "", "k"); err != nil {
			return err
		}
		if err := errors.Join(step(ctx, "load"), step(ctx, "load")); err != nil {
			return err
		}
		if err := ctx.Sleep(time.Second); err != nil {
			return err
		}
		_, err := ctx.AskUser(UserInputRequest{Prompt: "In the workflow?"})
		return err
	}
	var events []string
	for {
		paused, err := run.dispatch(t, workflow)
		var waiting *WaitingForUserInputError
		if errors.As(err, &waiting) {
			events = append(events, strings.Replace(waiting.pause["step_events"], `"counts_tries":"true",`, "", 1))
			run.metadata = maps.Clone(waiting.pause)
			run.metadata["user_response"] = "yes"
		} else if err != nil {
			t.Fatal(err)
		} else if !paused {
			break
		}
	}

	id := func(parent string, kind pb.ActivationKind, key string) string {
		return activationID("project-1", "run-1", parent, kind, key)
	}
	const stepKind, timerKind = pb.ActivationKind_ACTIVATION_KIND_STEP, pb.ActivationKind_ACTIVATION_KIND_TIMER
	plain := id("", stepKind, "step:plain:0")
	declared := id("", stepKind, "step:retried:k")
	want := []string{
		plain, id(plain, stepKind, "step:load:0"), id(plain, stepKind, "step:load:1"), id(plain, stepKind, "step:refused:0"),
		id(plain, timerKind, "pause:"+plain+":0"),
		declared, id(declared, stepKind, "step:load:mine"),
		id("", stepKind, "step:load:0"), id("", stepKind, "step:load:1"), id("", timerKind, "sleep:0"),
	}
	got := slices.Sorted(maps.Keys(run.runtime.keys))
	if slices.Sort(want); !slices.Equal(got, want) {
		t.Errorf("activations = %q, want %q", run.runtime.keys, want)
	}
	inStep := `"q:0":"` + questionID(plain, 0) + `"`
	if want := []string{`{` + inStep + `}`, `{"0":"yes",` + inStep + `,"q:1":"0"}`}; !slices.Equal(events, want) {
		t.Errorf("step_events = %q, want %q", events, want)
	}
	for id, failure := range run.runtime.failures {
		if data := string(failure.GetErrorData().GetInlineData()); strings.Contains(data, "tries") {
			t.Errorf("the failure of %s says how it counts: %s", run.runtime.keys[id], data)
		}
	}
	if len(run.runtime.failures) != 3 {
		t.Errorf("%d recorded failures, want 3", len(run.runtime.failures))
	}
}
