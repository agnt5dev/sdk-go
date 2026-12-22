package agnt5

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// deployedScorerInput is what the platform sends a deployed scorer for an agent
// run, cut to the fields read here. An unset field is "" or 0. It has no trace.
const deployedScorerInput = `{
  "input": "Refund my order",
  "output": "done",
  "trace_eval_context": {
    "schema_version": "agnt5.eval.trace_eval_context.v1",
    "project_id": "project-1", "session_id": "session-1", "root_run_id": "run-1",
    "execution_steps": [
      {"index": 1, "kind": "workflow_step", "name": "resolve_ticket_0", "tool_name": "", "status": "completed"},
      {"index": 2, "kind": "llm_call", "name": "openai/gpt-6-luna", "tool_name": "", "tokens": 204, "status": "completed"},
      {"index": 3, "kind": "tool_call", "tool_name": "lookup_order", "status": "completed", "span_id": "span-1", "run_id": "run-1",
       "started_at": 1797445225464, "ended_at": 1797445225471, "duration_ms": 7, "arguments_ref": "", "error_code": ""},
      {"index": 4, "kind": "tool_call", "tool_name": "issue_refund", "status": "failed", "span_id": "", "started_at": 0, "ended_at": 0, "error_code": "TIMEOUT"},
      {"index": 5, "kind": "tool_call", "tool_name": "", "status": "completed"}
    ],
    "features": {"tool_call_count": 2, "total_tokens": 777}
  }
}`

func deployedScorerRequest(t *testing.T) ScorerRequest {
	t.Helper()
	var request ScorerRequest
	if err := json.Unmarshal([]byte(deployedScorerInput), &request); err != nil {
		t.Fatal(err)
	}
	return request
}

func TestScorerRequestReadsTraceEvalContext(t *testing.T) {
	request := deployedScorerRequest(t)

	if names := request.ToolCallNames(); !reflect.DeepEqual(names, []string{"lookup_order", "issue_refund"}) {
		t.Fatalf("names = %v", names)
	}
	if total := request.TotalTokens(); total != 777 {
		t.Fatalf("total tokens = %d", total)
	}
	want := []ToolCall{
		{
			Name: "lookup_order", SpanID: "span-1", Status: "completed",
			StartedAt: 1797445225464, EndedAt: 1797445225471, TimestampNS: 1797445225464000000,
			Metadata: map[string]any{"run_id": "run-1", "duration_ms": float64(7)},
		},
		{Name: "issue_refund", Status: "failed", Metadata: map[string]any{"error_code": "TIMEOUT"}},
	}
	if calls := request.ToolCalls(); !reflect.DeepEqual(calls, want) {
		t.Fatalf("calls = %#v", calls)
	}
}

func TestScorerRequestReadsTypedTraceEvalContext(t *testing.T) {
	typed := TraceEvalContext{
		ExecutionSteps: []TraceEvalExecutionStep{{Index: 1, Kind: "tool_call", ToolName: "search", StartedAt: 1797445225464}},
		Features:       TraceEvalFeatures{TotalTokens: 42},
	}
	for name, value := range map[string]any{"value": typed, "pointer": &typed} {
		t.Run(name, func(t *testing.T) {
			request := ScorerRequest{TraceEvalContext: value}
			calls := request.ToolCalls()
			if len(calls) != 1 || calls[0].Name != "search" || calls[0].StartedAt != 1797445225464 {
				t.Fatalf("calls = %#v", calls)
			}
			if total := request.TotalTokens(); total != 42 {
				t.Fatalf("total tokens = %d", total)
			}
		})
	}
}

func TestScorerRequestPrefersTraceOverContext(t *testing.T) {
	toolEvent := TraceEvent{EventType: "tool_call.completed", EventID: "tool", CorrelationID: "a", Data: map[string]any{"tool_name": "search", "arguments": map[string]any{"q": "x"}}}
	modelEvent := TraceEvent{EventType: "lm.completed", EventID: "model", CorrelationID: "b", Data: map[string]any{"total_tokens": 5}}

	request := deployedScorerRequest(t)
	request.Trace = []TraceEvent{toolEvent, modelEvent}
	calls := request.ToolCalls()
	if len(calls) != 1 || calls[0].Name != "search" || !reflect.DeepEqual(calls[0].Arguments, map[string]any{"q": "x"}) {
		t.Fatalf("calls = %#v", calls)
	}
	if total := request.TotalTokens(); total != 5 {
		t.Fatalf("total tokens = %d", total)
	}

	// Each helper falls back on its own when the trace lacks what it needs.
	request.Trace = []TraceEvent{toolEvent}
	if total := request.TotalTokens(); total != 777 {
		t.Fatalf("total tokens without model events = %d", total)
	}
	request.Trace = []TraceEvent{modelEvent}
	if names := request.ToolCallNames(); !reflect.DeepEqual(names, []string{"lookup_order", "issue_refund"}) {
		t.Fatalf("names without tool events = %v", names)
	}
}

func TestScorerRequestToleratesMissingOrMalformedContext(t *testing.T) {
	for _, raw := range []string{
		`null`, `{}`, `[]`, `"text"`,
		`{"execution_steps": null, "features": null}`,
		`{"execution_steps": "x", "features": []}`,
		`{"execution_steps": [null, "x", {"kind": "tool_call"}, {"kind": "tool_call", "tool_name": 3}], "features": {"total_tokens": "many"}}`,
	} {
		t.Run(raw, func(t *testing.T) {
			var request ScorerRequest
			if err := json.Unmarshal([]byte(`{"trace_eval_context": `+raw+`}`), &request); err != nil {
				t.Fatal(err)
			}
			if calls := request.ToolCalls(); calls == nil || len(calls) != 0 {
				t.Fatalf("calls = %#v", calls)
			}
			if names := request.ToolCallNames(); names == nil || len(names) != 0 {
				t.Fatalf("names = %#v", names)
			}
			if total := request.TotalTokens(); total != 0 {
				t.Fatalf("total tokens = %d", total)
			}
		})
	}

	// One bad step doesn't hide the good ones.
	request := ScorerRequest{TraceEvalContext: map[string]any{"execution_steps": []any{
		"x", map[string]any{"kind": "tool_call", "tool_name": "search", "started_at": "soon"},
	}}}
	if names := request.ToolCallNames(); !reflect.DeepEqual(names, []string{"search"}) {
		t.Fatalf("names = %v", names)
	}
}

// The judge already gets trace_eval_context, so a second list reads as repeats.
func TestAgentJudgeEvidenceListsContextToolCallsOnce(t *testing.T) {
	model := &judgeRecordingModel{}
	request := deployedScorerRequest(t)
	request.Config = map[string]any{"model": "gpt-test"}
	result, err := NewScorerRegistry().Run(WithLLMJudgeModel(context.Background(), model), "agent_judge", request)
	if err != nil {
		t.Fatal(err)
	}
	if sources := result.Metadata["evidence_sources"]; !reflect.DeepEqual(sources, []string{"trace_eval_context"}) {
		t.Fatalf("evidence sources = %v", sources)
	}
	if len(model.requests) != 1 {
		t.Fatalf("judge requests = %d", len(model.requests))
	}
	prompt, err := json.Marshal(model.requests[0].Messages)
	if err != nil {
		t.Fatal(err)
	}
	if count := strings.Count(string(prompt), "lookup_order"); count != 1 {
		t.Fatalf("prompt lists lookup_order %d times", count)
	}
}

func TestRegisteredScorerReadsPlatformPayload(t *testing.T) {
	const name = "test_reads_platform_payload"
	worker := NewWorker("scorer-worker")
	err := RegisterScorer(worker, ScorerConfig{
		Name: name,
		Handler: func(_ context.Context, request ScorerRequest) (ScorerResult, error) {
			return ScorerResult{Score: 1, Passed: true, Metadata: map[string]any{
				"tools": request.ToolCallNames(), "tokens": request.TotalTokens(), "trace_events": len(request.Trace),
			}}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { DefaultScorerRegistry().removeCustom(name) })

	result, err := worker.invoke(context.Background(), Invocation{ComponentName: name, ComponentType: ComponentTypeScorer, Input: []byte(deployedScorerInput)})
	if err != nil {
		t.Fatal(err)
	}
	var score ScorerResult
	if err := json.Unmarshal(result.Output, &score); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"tools": []any{"lookup_order", "issue_refund"}, "tokens": float64(777), "trace_events": float64(0)}
	if !reflect.DeepEqual(score.Metadata, want) {
		t.Fatalf("metadata = %#v", score.Metadata)
	}
}
