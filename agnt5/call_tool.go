package agnt5

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// CallTool calls a tool from a handler and records the call, as an agent does
// for the tools that its model calls. The run then shows the call, and a run
// that continues on another worker gets the recorded result without running the
// tool again:
//
//	receipt, err := agnt5.CallTool[Receipt](ctx, postSlack, map[string]any{"text": "Hi"})
//
// The tool's result is saved as JSON and decoded into T, on the first run as on
// a replay. T can be any, which gives what JSON decodes to: a struct comes back
// as a map, and a number as a float64.
//
// An error the tool returns is returned as it is. If the run fails on it and is
// tried again, the call runs again only when the tool's recovery policy is
// RecoveryPolicyIdempotentRetry or RecoveryPolicyDurableSteps. With any other,
// the tool may have done its work, so the call returns an *ActivationError that
// matches ErrActivationUnknownOutcome. ActivationFromContext gives the tool an
// idempotency key that is the same each time the call runs.
//
// Calls are known by the tool's name and their order, and calls from goroutines
// have no order. Put each of those in a step of its own, with StepWithKey.
//
// A tool made with WithoutDurableToolActivation isn't recorded, and neither is a
// call in a run whose runtime doesn't record tool calls. Such a call runs again
// each time the run resumes.
func CallTool[T any](ctx *Context, tool Tool, input map[string]any) (T, error) {
	var out, zero T
	if ctx == nil {
		return zero, context.Canceled
	}
	if strings.TrimSpace(tool.Name) == "" {
		return zero, ErrInvalidComponentName
	}
	if tool.Handler == nil {
		return zero, ErrNilHandler
	}
	payload, err := callToolFromHandler(ctx, tool, cloneAnyMap(input))
	if err != nil {
		return zero, err
	}
	if err := json.Unmarshal(payload, &out); err != nil {
		return zero, fmt.Errorf("agnt5: decode the result of tool %q: %w", tool.Name, err)
	}
	return out, nil
}

// callToolFromHandler returns the JSON of the tool's result.
func callToolFromHandler(ctx *Context, tool Tool, input map[string]any) ([]byte, error) {
	if toolTakesDurablePath(ctx, tool) {
		var recorded []byte
		_, err := invokeAgentToolWithOptions(ctx, tool, "", input, agentToolCallOptions{
			logicalKey:     ctx.nextActivationKey("tool", tool.Name),
			recordedOutput: &recorded,
		})
		return recorded, err
	}
	// The runtime sends these events for a call it records.
	correlationID, startedAt := newCorrelationID("tool"), time.Now()
	emit := func(eventType string, data map[string]any) {
		data["operation"] = "tool_call"
		data["tool_name"] = tool.Name
		_ = ctx.Emit(lifecycleEvent(eventType, tool.Name, "tool", correlationID, ctx.parentCorrelationID(), data))
	}
	emit("tool_call.started", map[string]any{"input_data": cloneAnyMap(input)})
	output, err := tool.Handler(ctx, input)
	var payload []byte
	if err == nil {
		if payload, err = json.Marshal(output); err != nil {
			err = fmt.Errorf("agnt5: encode tool %q output: %w", tool.Name, err)
		}
	}
	if err != nil {
		// A pause isn't a failed call: the tool is called again for its answer.
		if !IsWaitingForUserInput(err) {
			emit("tool_call.failed", map[string]any{"error": err.Error(), "duration_ms": time.Since(startedAt).Milliseconds()})
		}
		return nil, err
	}
	emit("tool_call.completed", map[string]any{"output_data": json.RawMessage(payload), "duration_ms": time.Since(startedAt).Milliseconds()})
	return payload, nil
}
