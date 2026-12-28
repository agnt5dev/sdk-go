package agnt5

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

type agentJudgeReplyModel struct {
	reply   string
	request GenerateRequest
}

func (m *agentJudgeReplyModel) Generate(_ context.Context, request GenerateRequest) (GenerateResponse, error) {
	m.request = request
	return GenerateResponse{Content: m.reply}, nil
}

// runJudgeOnReply runs a built-in judge on a scripted reply. It returns the
// result and the system and user prompts.
func runJudgeOnReply(name, reply string, config map[string]any) (ScorerResult, string, string, error) {
	model := &agentJudgeReplyModel{reply: reply}
	settings := map[string]any{"model": "gpt-5-mini"}
	for key, value := range config {
		settings[key] = value
	}
	result, err := NewScorerRegistry().Run(WithLLMJudgeModel(context.Background(), model), name, ScorerRequest{
		Input: map[string]any{"context": "A refund."}, Output: "Refunded.", Config: settings,
	})
	var system, user string
	if len(model.request.Messages) == 2 {
		system, user = model.request.Messages[0].Content, model.request.Messages[1].Content
	}
	return result, system, user, err
}

func TestAgentJudgePromptNamesFieldsAndScale(t *testing.T) {
	result, system, _, err := runJudgeOnReply("agent_judge", `{"score":0.2,"passed":false,"explanation":"Only one charge exists."}`, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"score": a number between 0.0 and 1.0`, `"passed"`, `"explanation"`} {
		if !strings.Contains(system, want) {
			t.Errorf("system prompt has no %s:\n%s", want, system)
		}
	}
	if result.Score != 0.2 || result.Passed || result.Explanation != "Only one charge exists." {
		t.Fatalf("result = %+v", result)
	}
}

func TestAgentJudgeRejectsScoreOutsideScale(t *testing.T) {
	for _, score := range []string{"2", "1.01", "-1", "85"} {
		for _, extra := range []string{"", `,"passed":true`, `,"passed":false`} {
			reply := fmt.Sprintf(`{"score":%s,"verdict":"fail"%s}`, score, extra)
			t.Run(reply, func(t *testing.T) {
				result, _, _, err := runJudgeOnReply("agent_judge", reply, nil)
				if err == nil || !strings.Contains(err.Error(), "between 0 and 1, got "+score) {
					t.Fatalf("result = %+v, error = %v", result, err)
				}
			})
		}
	}
}

func TestAgentJudgeCountsScoresOnScale(t *testing.T) {
	for score, passed := range map[float64]bool{0: false, 0.7: true, 1: true} {
		result, _, _, err := runJudgeOnReply("agent_judge", fmt.Sprintf(`{"score":%v}`, score), nil)
		if err != nil || result.Score != score || result.Passed != passed {
			t.Errorf("score %v: result = %+v, error = %v", score, result, err)
		}
	}
}

func TestAgentJudgeKeepsCustomSystemPrompt(t *testing.T) {
	_, system, _, err := runJudgeOnReply("agent_judge", `{"score":1}`, map[string]any{"system_prompt": "Judge refunds only."})
	if err != nil || system != "Judge refunds only." {
		t.Fatalf("system prompt = %q, error = %v", system, err)
	}
}

func TestAgentJudgeUsesChoiceScores(t *testing.T) {
	config := map[string]any{"choice_scores": map[string]any{"Bad": 0.0, "Good": 1.0}}
	for _, reply := range []string{`{"label":"Bad","score":4}`, `{"passed":false,"score":4}`} {
		result, system, _, err := runJudgeOnReply("agent_judge", reply, config)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(system, `"score"`) || !strings.Contains(system, `"label"`) {
			t.Errorf("system prompt = %s", system)
		}
		if result.Label != "Bad" || result.Score != 0 || result.Passed {
			t.Errorf("%s: result = %+v", reply, result)
		}
	}
}

func TestAgentJudgeUsesOutputSchemaAndCoT(t *testing.T) {
	_, _, user, err := runJudgeOnReply("agent_judge", `{"score":1}`, map[string]any{
		"use_cot": true, "output_schema": map[string]any{"refund_id": "string"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"refund_id", "Reason through the rubric"} {
		if !strings.Contains(user, want) {
			t.Errorf("prompt has no %q:\n%s", want, user)
		}
	}
}

func TestOtherJudgesStillCapScore(t *testing.T) {
	config := map[string]any{"criteria": "Is it right?", "context_fields": []any{"input.context"}}
	for _, name := range []string{"llm_judge", "correctness", "faithfulness", "goal_success"} {
		result, _, _, err := runJudgeOnReply(name, `{"score":4}`, config)
		if err != nil || result.Score != 1 || !result.Passed {
			t.Errorf("%s: result = %+v, error = %v", name, result, err)
		}
	}
}
