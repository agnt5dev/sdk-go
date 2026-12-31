package agnt5

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

const claudeThinkingTurn = `[
	{"type":"thinking","thinking":"","signature":"sig-1"},
	{"type":"redacted_thinking","data":"redacted-1"},
	{"type":"text","text":"Checking."},
	{"type":"thinking","thinking":"Paris, France.","signature":"sig-2"},
	{"type":"tool_use","id":"toolu_1","name":"weather","input":{"city":"Paris"}},
	{"type":"tool_use","id":"toolu_2","name":"weather","input":{"city":"Lyon"}}
]`

const claudeTurnWithoutThinking = `[
	{"type":"text","text":"Checking."},
	{"type":"tool_use","id":"toolu_1","name":"weather","input":{"city":"Paris"}},
	{"type":"tool_use","id":"toolu_2","name":"weather","input":{"city":"Lyon"}}
]`

const claudeTextTurn = `[{"type":"text","text":"20C."}]`

type stubReply struct {
	status int
	body   string
}

func claudeReply(content string) stubReply {
	return stubReply{http.StatusOK, `{"id":"msg_1","model":"claude-opus-5-6","stop_reason":"tool_use","content":` + content + `}`}
}

// stubClaude answers with one reply per request and records the bodies.
func stubClaude(t *testing.T, replies ...stubReply) (*AnthropicModel, *[]map[string]any) {
	t.Helper()
	var seen []map[string]any
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		var body map[string]any
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		seen = append(seen, body)
		if len(seen) > len(replies) {
			t.Fatalf("unexpected request %d", len(seen))
		}
		reply := replies[len(seen)-1]
		return jsonResponse(req, reply.status, reply.body), nil
	})}
	return NewAnthropicModel(AnthropicConfig{
		BaseURL: "http://provider.test", APIKey: "test", Model: "claude-opus-5-6", HTTPClient: client,
	}), &seen
}

func weatherMessages() []Message {
	return []Message{{Role: MessageRoleUser, Content: "Weather in Paris?"}}
}

// nextClaudeStep sends the reply back as the agent loop does, after the
// journal round trip a durable run makes.
func nextClaudeStep(t *testing.T, reply GenerateResponse) []Message {
	t.Helper()
	encoded, err := json.Marshal(reply)
	if err != nil {
		t.Fatal(err)
	}
	var recorded GenerateResponse
	if err := json.Unmarshal(encoded, &recorded); err != nil {
		t.Fatal(err)
	}
	messages := append(weatherMessages(), Message{
		Role: MessageRoleAssistant, Content: recorded.Content, ToolCalls: cloneToolCalls(recorded.ToolCalls),
	})
	for _, call := range recorded.ToolCalls {
		messages = append(messages, Message{Role: MessageRoleTool, ToolCallID: call.ID, Content: "20C"})
	}
	return messages
}

func mustGenerate(t *testing.T, model *AnthropicModel, request GenerateRequest) GenerateResponse {
	t.Helper()
	response, err := model.Generate(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	return response
}

func assertAssistantContent(t *testing.T, body map[string]any, want string) {
	t.Helper()
	var expected any
	if err := json.Unmarshal([]byte(want), &expected); err != nil {
		t.Fatal(err)
	}
	got := body["messages"].([]any)[1].(map[string]any)["content"]
	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("assistant content = %v\nwant %v", got, expected)
	}
}

func TestClaudeGetsItsThinkingBackUnchangedAndInOrder(t *testing.T) {
	model, seen := stubClaude(t, claudeReply(claudeThinkingTurn), claudeReply(claudeTextTurn))
	reply := mustGenerate(t, model, GenerateRequest{Messages: weatherMessages()})
	mustGenerate(t, model, GenerateRequest{Messages: nextClaudeStep(t, reply)})
	assertAssistantContent(t, (*seen)[1], claudeThinkingTurn)
}

func TestClaudeRefusingOldThinkingDoesNotFailTheRun(t *testing.T) {
	refusal := stubReply{http.StatusBadRequest, "{\"error\":{\"message\":\"messages.1.content.0: Invalid `signature` in `thinking` block. The block is bound to a different conversation.\"}}"}
	model, seen := stubClaude(t, claudeReply(claudeThinkingTurn), refusal, claudeReply(claudeTextTurn))
	reply := mustGenerate(t, model, GenerateRequest{Messages: weatherMessages()})
	mustGenerate(t, model, GenerateRequest{Messages: nextClaudeStep(t, reply)})
	assertAssistantContent(t, (*seen)[1], claudeThinkingTurn)
	assertAssistantContent(t, (*seen)[2], claudeTurnWithoutThinking)
}

func TestAnotherClaude400IsNotSentAgain(t *testing.T) {
	refusal := stubReply{http.StatusBadRequest, `{"error":{"message":"prompt is too long"}}`}
	model, seen := stubClaude(t, claudeReply(claudeThinkingTurn), refusal)
	reply := mustGenerate(t, model, GenerateRequest{Messages: weatherMessages()})
	_, err := model.Generate(context.Background(), GenerateRequest{Messages: nextClaudeStep(t, reply)})
	if err == nil || !strings.Contains(err.Error(), "prompt is too long") || len(*seen) != 2 {
		t.Fatalf("err = %v after %d requests", err, len(*seen))
	}
}

func TestAnEditedClaudeReplyGoesBackWithoutItsThinking(t *testing.T) {
	model, seen := stubClaude(t, claudeReply(claudeThinkingTurn), claudeReply(claudeTextTurn))
	reply := mustGenerate(t, model, GenerateRequest{Messages: weatherMessages()})
	reply.Content = "Looking."
	mustGenerate(t, model, GenerateRequest{Messages: nextClaudeStep(t, reply)})
	assertAssistantContent(t, (*seen)[1], strings.Replace(claudeTurnWithoutThinking, "Checking.", "Looking.", 1))
}

func TestClaudeThinkingThatCannotBeSentBackIsNotKept(t *testing.T) {
	hosted := `[{"type":"thinking","thinking":"","signature":"sig-1"},
		{"type":"server_tool_use","id":"srv_1","name":"web_search","input":{}},
		{"type":"tool_use","id":"toolu_1","name":"weather","input":{}}]`
	// The body is recorded beside the calls, so this fits once but not twice.
	oversized := `[{"type":"thinking","thinking":"","signature":"` + strings.Repeat("s", 130<<10) + `"},
		{"type":"tool_use","id":"toolu_1","name":"weather","input":{}}]`
	for name, content := range map[string]string{"hosted tool": hosted, "too large to record": oversized} {
		model, _ := stubClaude(t, claudeReply(content))
		reply := mustGenerate(t, model, GenerateRequest{Messages: weatherMessages()})
		if hasKeptThinking(reply.ToolCalls) {
			t.Errorf("%s: thinking was kept", name)
		}
	}
}

func TestAReplacementWorkerSendsBackTheThinkingBehindARecordedCall(t *testing.T) {
	model, seen := stubClaude(t, claudeReply(claudeThinkingTurn), claudeReply(claudeTextTurn), claudeReply(claudeTextTurn))
	tool, err := NewTool("weather", func(context.Context, map[string]any) (any, error) { return "20C", nil })
	if err != nil {
		t.Fatal(err)
	}
	agent, err := NewAgent("forecaster", WithAgentModel(model), WithAgentTools(tool))
	if err != nil {
		t.Fatal(err)
	}
	journal := newReplayJournal()
	run := func() {
		t.Helper()
		ctx := newContext(context.Background(), newActivationTestContext(&recordingActivationWriter{}).invocation, journal, "project-1")
		if _, err := agent.Run(ctx, AgentInput{Message: "Weather in Paris?"}); err != nil {
			t.Fatal(err)
		}
	}
	run()
	// The second worker finds everything recorded but the last model call.
	last := journal.beginRequests[len(journal.beginRequests)-1]
	delete(journal.outputs, activationID(last.GetProjectId(), last.GetRunId(), last.GetParentActivationId(), last.GetKind(), last.GetStableKey()))
	run()
	if len(*seen) != 3 {
		t.Fatalf("Claude was called %d times, want 3", len(*seen))
	}
	assertAssistantContent(t, (*seen)[2], claudeThinkingTurn)
	if !reflect.DeepEqual((*seen)[1], (*seen)[2]) {
		t.Fatalf("the resumed request differs:\n%v\n%v", (*seen)[1], (*seen)[2])
	}
}

func TestKeptThinkingStaysOutOfTraceMessages(t *testing.T) {
	model, _ := stubClaude(t, claudeReply(claudeThinkingTurn))
	messages := nextClaudeStep(t, mustGenerate(t, model, GenerateRequest{Messages: weatherMessages()}))
	shown, err := json.Marshal([]any{eventMessages(messages), callsWithoutThinking(messages[1].ToolCalls)})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(shown), "sig-1") || !strings.Contains(string(shown), "toolu_1") {
		t.Fatalf("shown = %s", shown)
	}
	if !hasKeptThinking(messages[1].ToolCalls) {
		t.Fatal("showing the messages removed the thinking from them")
	}
}

// Each reply is under the limit for one, but their thinking together isn't.
func TestAnAgentsResultLeavesTheThinkingOut(t *testing.T) {
	big := strings.Repeat("s", 70<<10)
	turn := claudeReply(`[{"type":"thinking","thinking":"","signature":"` + big + `"},{"type":"tool_use","id":"toolu_1","name":"weather","input":{}}]`)
	model, seen := stubClaude(t, turn, turn, turn, turn, claudeReply(claudeTextTurn))
	tool, err := NewTool("weather", func(context.Context, map[string]any) (any, error) { return "20C", nil })
	if err != nil {
		t.Fatal(err)
	}
	agent, err := NewAgent("forecaster", WithAgentModel(model), WithAgentTools(tool))
	if err != nil {
		t.Fatal(err)
	}
	ctx := newContext(context.Background(), Invocation{ID: "run-1", RunID: "run-1", ComponentType: ComponentTypeAgent}, nil, "")
	result, err := agent.Run(ctx, AgentInput{Message: "Weather in Paris?"})
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > 16<<10 || !strings.Contains(string(encoded), "toolu_1") {
		t.Fatalf("the result is %d bytes", len(encoded))
	}
	last, err := json.Marshal((*seen)[len(*seen)-1])
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(last), big); got != 4 {
		t.Fatalf("the last request had %d of the 4 thinking blocks", got)
	}
}

func TestEffortReachesTheClaudeModelsThatTakeIt(t *testing.T) {
	for _, test := range []struct{ model, effort, sent string }{
		{"claude-opus-5-6", "high", "high"},
		{"claude-opus-4-5", "medium", "medium"},
		{"claude-haiku-5-5", "minimal", "low"},
		{"claude-haiku-4-5", "high", ""},
		{"claude-sonnet-4-5", "high", ""},
		{"claude-opus-4-1", "high", ""},
	} {
		model, seen := stubClaude(t, claudeReply(claudeTextTurn))
		mustGenerate(t, model, GenerateRequest{Model: test.model, ReasoningEffort: test.effort, Messages: weatherMessages()})
		config, _ := (*seen)[0]["output_config"].(map[string]any)
		if sent, _ := config["effort"].(string); sent != test.sent {
			t.Errorf("%s with %s: sent %q, want %q", test.model, test.effort, sent, test.sent)
		}
	}
}
