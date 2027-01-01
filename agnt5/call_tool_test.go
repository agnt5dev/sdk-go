package agnt5

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

type testReceipt struct {
	ID     string `json:"id"`
	Amount int64  `json:"amount"`
}

// bigAmount loses its last digit as a float64.
const bigAmount = int64(9007199254740993)

func newCallToolTool(t *testing.T, name string, handler ToolHandler, opts ...ToolOption) Tool {
	t.Helper()
	tool, err := NewTool(name, handler, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return tool
}

func toolKeys(begins []*pb.BeginActivationRequest) (keys []string) {
	for _, begin := range begins {
		if begin.GetKind() == pb.ActivationKind_ACTIVATION_KIND_TOOL {
			keys = append(keys, begin.GetStableKey())
		}
	}
	return keys
}

func TestCallToolRecordsTheCallAndReplaysIt(t *testing.T) {
	journal := newDeclaredJournal()
	runs, idempotencyKeys := 0, []string{}
	charge := newCallToolTool(t, "charge", func(ctx context.Context, input map[string]any) (any, error) {
		runs++
		execution, ok := ActivationFromContext(ctx)
		if !ok || input["order"] != "ord_1" {
			t.Errorf("handler got %v with %+v", input, execution)
		}
		idempotencyKeys = append(idempotencyKeys, execution.IdempotencyKey)
		return testReceipt{ID: "r_1", Amount: bigAmount}, nil
	})
	// The second pass is a new worker that continues the run.
	for range 2 {
		ctx := declaredContext(journal, "run-1")
		for range 2 {
			receipt, err := CallTool[testReceipt](ctx, charge, map[string]any{"order": "ord_1"})
			if err != nil || receipt != (testReceipt{ID: "r_1", Amount: bigAmount}) {
				t.Fatalf("receipt = %+v, %v", receipt, err)
			}
		}
		for _, event := range ctx.Events() {
			if strings.HasPrefix(event.Type, "tool_call.") {
				t.Fatalf("sent %s, which the runtime writes itself", event.Type)
			}
		}
	}
	if runs != 2 || idempotencyKeys[0] == "" || idempotencyKeys[0] == idempotencyKeys[1] {
		t.Fatalf("ran %d times with keys %v, want each of the two calls once", runs, idempotencyKeys)
	}
	if got, want := toolKeys(journal.begins), []string{"tool:charge:0", "tool:charge:1", "tool:charge:0", "tool:charge:1"}; !slices.Equal(got, want) {
		t.Fatalf("keys = %v, want %v", got, want)
	}
	var input map[string]any
	if err := json.Unmarshal(journal.begins[0].GetInputData(), &input); err != nil || input["name"] != "charge" {
		t.Fatalf("input data = %v, %v", input, err)
	}
	if arguments, _ := input["arguments"].(map[string]any); arguments["order"] != "ord_1" {
		t.Fatalf("input data = %v", input)
	}
}

// A result decodes the same way on the first run as on a replay, so code that
// works once works on a resumed run too.
func TestCallToolGivesTheSameValueWhenReplayed(t *testing.T) {
	journal := newDeclaredJournal()
	charge := newCallToolTool(t, "charge", func(context.Context, map[string]any) (any, error) {
		return testReceipt{ID: "r_1", Amount: 5}, nil
	})
	for range 2 {
		out, err := CallTool[any](declaredContext(journal, "run-1"), charge, nil)
		if err != nil || out.(map[string]any)["id"] != "r_1" {
			t.Fatalf("out = %#v, %v", out, err)
		}
	}
	if _, err := CallTool[int](declaredContext(journal, "run-1"), charge, nil); err == nil || !strings.Contains(err.Error(), `tool "charge"`) {
		t.Fatalf("err = %v, want one that says which tool's result doesn't fit", err)
	}
}

// A call inside a step belongs to it, and each try of a step calls its tools
// again, as it does its model calls.
func TestCallToolInsideAStepThatIsTriedAgain(t *testing.T) {
	journal := newDeclaredJournal()
	ctx := declaredContext(journal, "run-1")
	ctx.shared.registry = retryRegistry(t)
	runs := 0
	tool := newCallToolTool(t, "post", func(context.Context, map[string]any) (any, error) { runs++; return runs, nil })
	out, err := Step(ctx, "charge", func(ctx *Context) (int, error) {
		n, err := CallTool[int](ctx, tool, nil)
		if err == nil && n == 1 {
			err = errors.New("try again")
		}
		return n, err
	})
	if err != nil || out != 2 {
		t.Fatalf("out = %d, %v", out, err)
	}
	if got := toolKeys(journal.begins); !slices.Equal(got, []string{"tool:post:0", "tool:post:1"}) {
		t.Fatalf("keys = %v", got)
	}
	for _, begin := range journal.begins {
		if begin.GetKind() == pb.ActivationKind_ACTIVATION_KIND_TOOL && begin.GetParentActivationId() == "" {
			t.Fatal("the call doesn't say which step it is inside")
		}
	}
	// A run that pauses saves how many calls the failed tries made.
	found := false
	for counter, count := range ctx.shared.callsBefore {
		found = found || counter.namespace == "tool:post" && count == 1
	}
	if !found {
		t.Fatalf("calls before = %v", ctx.shared.callsBefore)
	}
}

func TestCallToolFailureFollowsTheRecoveryPolicy(t *testing.T) {
	declined := errors.New("declined")
	for policy, retryable := range map[RecoveryPolicy]bool{
		RecoveryPolicyUnknownOutcome: false, RecoveryPolicyIdempotentRetry: true, RecoveryPolicyDurableSteps: true,
	} {
		writer := &recordingActivationWriter{}
		tool := newCallToolTool(t, "charge", func(context.Context, map[string]any) (any, error) { return nil, declined }, WithToolRecoveryPolicy(policy))
		if _, err := CallTool[any](newActivationTestContext(writer), tool, nil); err != declined {
			t.Fatalf("%s: err = %v, want the tool's own", policy, err)
		}
		if len(writer.failRequests) != 1 || writer.failRequests[0].GetRetryable() != retryable {
			t.Fatalf("%s: failures = %v", policy, writer.failRequests)
		}
	}
}

// Each call is made in a new attempt of the run.
func TestCallToolTakesInjectedFaults(t *testing.T) {
	for name, test := range map[string]struct {
		fault *pb.ActivationInjectedFaultReceipt
		check func(*testing.T, error)
	}{
		"error": {errorFault(true), func(t *testing.T, err error) { requireFaultError(t, err, faultMessage, true) }},
		"timeout": {timeoutFault(true), func(t *testing.T, err error) {
			if err != context.DeadlineExceeded {
				t.Fatalf("err = %v", err)
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			journal, runs := newFaultJournal(test.fault, pb.ActivationKind_ACTIVATION_KIND_TOOL, 2), 0
			tool := newCallToolTool(t, "post", func(context.Context, map[string]any) (any, error) {
				runs++
				return "posted", nil
			}, WithToolRecoveryPolicy(RecoveryPolicyIdempotentRetry))
			started := time.Now()
			for range 2 {
				_, err := CallTool[string](journal.context(), tool, nil)
				test.check(t, err)
			}
			out, err := CallTool[string](journal.context(), tool, nil)
			if err != nil || out != "posted" || runs != 1 || len(journal.failures) != 2 || !journal.failures[0].GetRetryable() {
				t.Fatalf("out = %q, %v after %d runs and failures %v", out, err, runs, journal.failures)
			}
			if took := time.Since(started); took > time.Second {
				t.Fatalf("took %v, but a tool has no timeout to wait for", took)
			}
		})
	}
}

// Without a runtime that records the call, it sends the events itself.
func TestCallToolWithoutARecordSendsItsEvents(t *testing.T) {
	newLocal := func() *Context {
		return newContext(context.Background(), Invocation{ID: "run-1", RunID: "run-1", ComponentType: ComponentTypeWorkflow}, nil, "")
	}
	ok := func(context.Context, map[string]any) (any, error) { return testReceipt{ID: "r_1", Amount: 5}, nil }
	for name, test := range map[string]struct {
		ctx     *Context
		tool    Tool
		want    []string
		wantErr bool
	}{
		"local":        {newLocal(), newCallToolTool(t, "charge", ok), []string{"tool_call.started", "tool_call.completed"}, false},
		"not recorded": {newActivationTestContext(&recordingActivationWriter{}), newCallToolTool(t, "charge", ok, WithoutDurableToolActivation()), []string{"tool_call.started", "tool_call.completed"}, false},
		"fails": {newLocal(), newCallToolTool(t, "charge", func(context.Context, map[string]any) (any, error) {
			return nil, errors.New("declined")
		}), []string{"tool_call.started", "tool_call.failed"}, true},
	} {
		t.Run(name, func(t *testing.T) {
			receipt, err := CallTool[testReceipt](test.ctx, test.tool, map[string]any{"order": "ord_1"})
			if (err != nil) != test.wantErr || err == nil && receipt.ID != "r_1" {
				t.Fatalf("receipt = %+v, %v", receipt, err)
			}
			if got := eventTypes(test.ctx.Events()); !slices.Equal(got, test.want) {
				t.Fatalf("events = %v, want %v", got, test.want)
			}
			events := test.ctx.Events()
			if events[0].CorrelationID == "" || events[0].CorrelationID != events[1].CorrelationID {
				t.Fatalf("the events aren't of one call: %+v", events)
			}
		})
	}
}

// A pause isn't a failed call: the tool is called again with the answer.
func TestCallToolThatAsksAPersonPausesTheRun(t *testing.T) {
	ctx := newActivationTestContext(&recordingActivationWriter{})
	tool := newCallToolTool(t, "confirm", func(ctx context.Context, _ map[string]any) (any, error) {
		return ctx.(*Context).AskUser(UserInputRequest{Prompt: "Post it?", Type: HITLApproval})
	}, WithoutDurableToolActivation())
	if _, err := CallTool[string](ctx, tool, nil); !IsWaitingForUserInput(err) {
		t.Fatalf("err = %v, want the pause", err)
	}
	if slices.Contains(eventTypes(ctx.Events()), "tool_call.failed") {
		t.Fatal("the pause was reported as a failure")
	}
}

func TestCallToolRefusesWhatItCannotCall(t *testing.T) {
	tool := newCallToolTool(t, "charge", func(context.Context, map[string]any) (any, error) { return nil, nil })
	ctx := newActivationTestContext(&recordingActivationWriter{})
	if _, err := CallTool[any](nil, tool, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("no context: %v", err)
	}
	if _, err := CallTool[any](ctx, Tool{Name: "charge"}, nil); !errors.Is(err, ErrNilHandler) {
		t.Fatalf("no handler: %v", err)
	}
	if _, err := CallTool[any](ctx, Tool{Handler: tool.Handler}, nil); !errors.Is(err, ErrInvalidComponentName) {
		t.Fatalf("no name: %v", err)
	}
}
