package agnt5

import (
	"context"
	"encoding/json"
	"maps"
	"reflect"
	"strings"
	"testing"
)

// judgeStep is a step as the platform sends it: every field, most of them empty.
func judgeStep(index int, tool string, fields map[string]any) map[string]any {
	step := map[string]any{
		"role": "", "summary_safe": "", "error_code": "", "result_hash": "", "arguments_ref": "",
		"tokens": nil, "flags": []any{},
		"index": index, "kind": "tool", "tool_name": tool, "status": "completed", "duration_ms": 0,
	}
	maps.Copy(step, fields)
	return step
}

func judgeTrace(steps ...any) map[string]any {
	return map[string]any{
		"schema_version": "v1", "root_run_id": "run-1", "evidence_refs": []any{"ref"},
		"redaction_policy_snapshot": map[string]any{"blocked_keys": []any{"arguments"}},
		"plan":                      map[string]any{"steps": []any{}},
		"execution_steps":           steps,
		"features":                  map[string]any{"tool_call_count": len(steps), "error_count": 0},
	}
}

func judgeRun() map[string]any {
	return judgeTrace(
		judgeStep(0, "lookup_order", map[string]any{"arguments_ref": "s3://bucket/args", "arguments_hash": "h1"}),
		judgeStep(1, "refund", map[string]any{"status": "failed", "error_code": "TIMEOUT"}),
	)
}

func judgePromptFor(t *testing.T, config map[string]any, trace any) string {
	t.Helper()
	model := &recordingModel{response: GenerateResponse{Content: `{"label":"Pass","explanation":"ok"}`}}
	full := map[string]any{"model": "gpt-test", "choice_scores": map[string]float64{"Pass": 1, "Fail": 0}}
	maps.Copy(full, config)
	_, err := runLLMJudge(WithLLMJudgeModel(context.Background(), model), ScorerRequest{
		Output: "refunded", Input: "refund O-1", Config: full, TraceEvalContext: trace,
	})
	if err != nil {
		t.Fatal(err)
	}
	return model.request.Messages[1].Content
}

func judgeContextIn(t *testing.T, prompt string) any {
	t.Helper()
	_, rest, _ := strings.Cut(prompt, "TRACE:")
	text, _, _ := strings.Cut(rest, "\n\n## Output")
	var value any
	if err := json.Unmarshal([]byte(text), &value); err != nil {
		t.Fatalf("context is not JSON: %v\n%s", err, text)
	}
	return value
}

func TestLLMJudgeContextHoldsTheRunsSteps(t *testing.T) {
	got := judgeContextIn(t, judgePromptFor(t, map[string]any{"prompt_template": "TRACE:{{context}}"}, judgeRun()))
	want := map[string]any{
		"execution_steps": []any{
			map[string]any{"index": 0.0, "kind": "tool", "tool_name": "lookup_order", "status": "completed", "duration_ms": 0.0, "arguments_hash": "h1"},
			map[string]any{"index": 1.0, "kind": "tool", "tool_name": "refund", "status": "failed", "duration_ms": 0.0, "error_code": "TIMEOUT"},
		},
		"features": map[string]any{"tool_call_count": 2.0, "error_count": 0.0},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("context = %v, want %v", got, want)
	}
}

func TestLLMJudgeContextReadsATypedTrace(t *testing.T) {
	trace := TraceEvalContext{
		SchemaVersion: TraceEvalContextSchema, RootRunID: "run-1",
		ExecutionSteps: []TraceEvalExecutionStep{{Kind: "tool", ToolName: "refund", ErrorCode: "TIMEOUT"}},
	}
	for name, value := range map[string]any{"value": trace, "pointer": &trace} {
		t.Run(name, func(t *testing.T) {
			got := judgeContextIn(t, judgePromptFor(t, map[string]any{"prompt_template": "TRACE:{{context}}"}, value)).(map[string]any)
			want := []any{map[string]any{"index": 0.0, "kind": "tool", "tool_name": "refund", "error_code": "TIMEOUT"}}
			if !reflect.DeepEqual(got["execution_steps"], want) {
				t.Fatalf("steps = %v, want %v", got["execution_steps"], want)
			}
		})
	}
}

func TestLLMJudgeContextUsesAConfiguredContextFirst(t *testing.T) {
	policy := map[string]any{"policy": "30 days"}
	for _, key := range []string{"context", "context_data"} {
		got := judgeContextIn(t, judgePromptFor(t, map[string]any{"prompt_template": "TRACE:{{ context }}", key: policy}, judgeRun()))
		if !reflect.DeepEqual(got, any(policy)) {
			t.Fatalf("%s: context = %v", key, got)
		}
	}
	got := judgeContextIn(t, judgePromptFor(t, map[string]any{"prompt_template": "TRACE:{{context}}", "context": ""}, judgeRun()))
	if trace, ok := got.(map[string]any); !ok || trace["execution_steps"] == nil {
		t.Fatalf("an empty configured context hid the trace: %v", got)
	}
}

func TestLLMJudgeIsSentTheTraceOnlyWhenAsked(t *testing.T) {
	for _, config := range []map[string]any{{"prompt_template": "Judge {{output}}"}, {"criteria": "Judge the output"}} {
		if with, without := judgePromptFor(t, config, judgeRun()), judgePromptFor(t, config, nil); with != without {
			t.Fatalf("%v: prompt changed with a trace:\n%s", config, with)
		}
	}
}

func TestLLMJudgeContextLetsATemplatePickOneField(t *testing.T) {
	prompt := judgePromptFor(t, map[string]any{"prompt_template": "TRACE:{{context.execution_steps.1.error_code}}."}, judgeRun())
	if !strings.Contains(prompt, "TRACE:TIMEOUT.") {
		t.Fatalf("prompt = %s", prompt)
	}
}

func TestLLMJudgeContextIsCutForALongRun(t *testing.T) {
	steps := make([]any, 2000)
	for index := range steps {
		steps[index] = judgeStep(index, "search", nil)
	}
	got := judgeContextIn(t, judgePromptFor(t, map[string]any{"prompt_template": "TRACE:{{context}}"}, judgeTrace(steps...))).(map[string]any)
	if got["truncated"] != true || len(got["evidence_excerpt"].(string)) != 20_000 {
		t.Fatalf("context was not cut: truncated = %v", got["truncated"])
	}
}

func TestLLMJudgeContextIsTheSameWhenATemplateAlsoPicksAField(t *testing.T) {
	steps := make([]any, 2000)
	for index := range steps {
		steps[index] = judgeStep(index, "search", map[string]any{"arguments_ref": "s3://bucket/args"})
	}
	for count, run := range map[string]map[string]any{"2": judgeRun(), "2000": judgeTrace(steps...)} {
		alone := judgePromptFor(t, map[string]any{"prompt_template": "TRACE:{{context}}"}, run)
		both := judgePromptFor(t, map[string]any{"prompt_template": "{{context.features.tool_call_count}} TRACE:{{context}}"}, run)
		if both != count+" "+alone || strings.Contains(both, "s3://") {
			t.Fatalf("%s steps: picking a field changed the context (%d characters, %d alone)", count, len(both), len(alone))
		}
	}
}

func TestLLMJudgeContextCutsALongPickedField(t *testing.T) {
	steps := make([]any, 2000)
	for index := range steps {
		steps[index] = judgeStep(index, "search", nil)
	}
	prompt := judgePromptFor(t, map[string]any{
		"prompt_template":    "{{context.execution_steps.1999.index}} TRACE:{{context.execution_steps}}",
		"max_evidence_chars": 5000,
	}, judgeTrace(steps...))
	if !strings.HasPrefix(prompt, "1999 ") {
		t.Fatalf("prompt starts with %q", prompt[:20])
	}
	got, ok := judgeContextIn(t, prompt).(map[string]any)
	if !ok || got["truncated"] != true || len(got["evidence_excerpt"].(string)) != 5000 {
		t.Fatalf("the picked field was not cut: %d characters", len(prompt))
	}
}

func TestLLMJudgeContextMissingFieldIsAConfigurationError(t *testing.T) {
	_, err := runLLMJudge(context.Background(), ScorerRequest{Output: "refunded", TraceEvalContext: judgeRun(), Config: map[string]any{
		"model": "gpt-test", "choice_scores": map[string]float64{"Pass": 1, "Fail": 0},
		"prompt_template": "{{context}} {{context.nope}}",
	}})
	if err == nil || !strings.Contains(err.Error(), "variable not found: context.nope") {
		t.Fatalf("err = %v", err)
	}
}

func TestLLMJudgeContextIsNullWithoutATrace(t *testing.T) {
	for _, trace := range []any{nil, "text", []any{}} {
		if got := judgeContextIn(t, judgePromptFor(t, map[string]any{"prompt_template": "TRACE:{{context}}"}, trace)); got != nil {
			t.Fatalf("%v: context = %v", trace, got)
		}
	}
}
