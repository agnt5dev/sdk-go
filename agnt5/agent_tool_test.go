package agnt5

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// specialistModel records what it was asked and answers, or fails.
type specialistModel struct {
	asked []string
	err   error
}

func (m *specialistModel) Generate(_ context.Context, request GenerateRequest) (GenerateResponse, error) {
	m.asked = append(m.asked, request.Messages[len(request.Messages)-1].Content)
	return GenerateResponse{Content: "Tokyo"}, m.err
}

func coordinatorWith(t *testing.T, args map[string]any, specialist *Agent) *Agent {
	t.Helper()
	tool := specialist.AsTool()
	agent, err := NewAgent("coordinator", WithAgentModel(oneToolModel{tool: tool.Name, args: args}), WithAgentTools(tool))
	if err != nil {
		t.Fatal(err)
	}
	return agent
}

func TestAgentAsToolDescribesItself(t *testing.T) {
	plain, err := NewAgent("Geo Expert.v2", WithAgentModel(&specialistModel{}))
	if err != nil {
		t.Fatal(err)
	}
	tool := plain.AsTool()
	if tool.Name != "ask_Geo_Expert_v2" || tool.Description != "Ask the Geo Expert.v2 agent for help" {
		t.Fatalf("tool = %q %q", tool.Name, tool.Description)
	}
	if !reflect.DeepEqual(tool.Schema["required"], []string{"message"}) {
		t.Fatalf("schema = %#v", tool.Schema)
	}
	instructed, err := NewAgent("geo", WithAgentModel(&specialistModel{}), WithAgentInstructions("Answer geography questions."))
	if err != nil {
		t.Fatal(err)
	}
	if got := instructed.AsTool().Description; got != "Answer geography questions." {
		t.Fatalf("description = %q", got)
	}
	if got := instructed.AsTool(WithToolDescription("Capitals only")).Description; got != "Capitals only" {
		t.Fatalf("description = %q", got)
	}
}

func TestAgentAsToolRunsTheSpecialistAsAChildOfTheRun(t *testing.T) {
	model := &specialistModel{}
	specialist, err := NewAgent("geo", WithAgentModel(model))
	if err != nil {
		t.Fatal(err)
	}
	writer := &recordingActivationWriter{}
	result, err := coordinatorWith(t, map[string]any{"message": "Capital of Japan?"}, specialist).
		Run(newActivationTestContext(writer), AgentInput{Message: "go"})
	if err != nil || result.Response != "got Tokyo" {
		t.Fatalf("result = %q, %v", result.Response, err)
	}
	if !reflect.DeepEqual(model.asked, []string{"Capital of Japan?"}) {
		t.Fatalf("specialist was asked %q", model.asked)
	}
	children := beginsOfKind(writer, pb.ActivationKind_ACTIVATION_KIND_CHILD)
	if len(children) != 1 || children[0].GetDisplayName() != "geo" {
		t.Fatalf("children = %v", children)
	}
	if tools := beginsOfKind(writer, pb.ActivationKind_ACTIVATION_KIND_TOOL); len(tools) != 0 {
		t.Fatalf("the specialist also began %d tool activations", len(tools))
	}
}

func TestAgentAsToolWithoutAMessageTellsTheModel(t *testing.T) {
	model := &specialistModel{}
	specialist, err := NewAgent("geo", WithAgentModel(model))
	if err != nil {
		t.Fatal(err)
	}
	result, err := coordinatorWith(t, nil, specialist).
		Run(newActivationTestContext(&recordingActivationWriter{}), AgentInput{Message: "go"})
	if err != nil || !strings.Contains(result.Response, `"message" must be a non-empty string`) || len(model.asked) != 0 {
		t.Fatalf("result = %q, %v, asked %q", result.Response, err, model.asked)
	}
}

func TestAgentAsToolFailureIsFinalAndReplaysTheSame(t *testing.T) {
	model := &specialistModel{err: errors.New("model is down")}
	specialist, err := NewAgent("geo", WithAgentModel(model))
	if err != nil {
		t.Fatal(err)
	}
	coordinator := coordinatorWith(t, map[string]any{"message": "Capital of Japan?"}, specialist)
	writer := &recordingActivationWriter{}
	first, err := coordinator.Run(newActivationTestContext(writer), AgentInput{Message: "go"})
	if err != nil || first.Response != "got Error: model is down" {
		t.Fatalf("first = %q, %v", first.Response, err)
	}
	var recorded *pb.FailActivationRequest
	for _, failure := range writer.failRequests {
		if failure.GetErrorCode() == childFailedCode {
			recorded = failure
		}
	}
	if recorded == nil || recorded.GetRetryable() {
		t.Fatalf("child failure = %v", recorded)
	}

	asked := len(model.asked)
	replay := &recordingActivationWriter{}
	replay.beginOverride = func(request *pb.BeginActivationRequest) *pb.BeginActivationResponse {
		if request.GetKind() != pb.ActivationKind_ACTIVATION_KIND_CHILD {
			return nil
		}
		return &pb.BeginActivationResponse{
			Outcome:        pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_UNKNOWN_OUTCOME,
			ActivationId:   recorded.GetActivationId(),
			Attempt:        1,
			UnknownOutcome: &pb.ActivationUnknownOutcomeReceipt{ErrorCode: recorded.GetErrorCode(), ErrorData: recorded.GetErrorData()},
		}
	}
	again, err := coordinator.Run(newActivationTestContext(replay), AgentInput{Message: "go"})
	if err != nil || again.Response != first.Response || len(model.asked) != asked {
		t.Fatalf("replay = %q, %v, specialist ran %d more times", again.Response, err, len(model.asked)-asked)
	}
}

func TestAgentAsToolFailsTheRunWhenTheSpecialistAsksAPerson(t *testing.T) {
	specialist := pausingAgent(t, AskUserTool(), map[string]any{"question": "Color?"})
	writer := &recordingActivationWriter{}
	_, err := coordinatorWith(t, map[string]any{"message": "Pick a color"}, specialist).
		Run(newActivationTestContext(writer), AgentInput{Message: "go"})
	if !errors.Is(err, ErrToolCannotPause) {
		t.Fatalf("error = %v", err)
	}
	if len(writer.failRequests) != 1 || writer.failRequests[0].GetErrorCode() != toolCannotPauseCode || writer.failRequests[0].GetRetryable() {
		t.Fatalf("failures = %v", writer.failRequests)
	}
	begin := &pb.BeginActivationResponse{UnknownOutcome: &pb.ActivationUnknownOutcomeReceipt{ErrorCode: toolCannotPauseCode}}
	if err := recordedChildFailure(begin, "asker"); !errors.Is(err, ErrToolCannotPause) {
		t.Fatalf("a retried run gets %v", err)
	}
}

func TestAgentAsToolRunsWithoutDurableActivations(t *testing.T) {
	model := &specialistModel{}
	specialist, err := NewAgent("geo", WithAgentModel(model))
	if err != nil {
		t.Fatal(err)
	}
	if out, err := specialist.AsTool().Handler(context.Background(), map[string]any{"message": "Capital?"}); err != nil || out != "Tokyo" {
		t.Fatalf("plain context = %v, %v", out, err)
	}
}

func TestHandoffFailureStaysRetryable(t *testing.T) {
	specialist, err := NewAgent("geo", WithAgentModel(&specialistModel{err: errors.New("model is down")}))
	if err != nil {
		t.Fatal(err)
	}
	writer := &recordingActivationWriter{}
	if _, err := runDelegatedChild(newActivationTestContext(writer), specialist, AgentInput{Message: "go"}, ChildJoinPolicyRequired); err == nil {
		t.Fatal("expected the child's error")
	}
	last := writer.failRequests[len(writer.failRequests)-1]
	if last.GetErrorCode() != childFailedCode || !last.GetRetryable() {
		t.Fatalf("handoff failure = %v", last)
	}
}

// runJournal answers a second run from what the first one recorded, as the
// runtime does, and notes every activation that had to run.
type runJournal struct {
	recordingActivationWriter
	inputs  map[string][]byte
	outputs map[string]*pb.ActivationPayload
	ran     []string
}

func newRunJournal() *runJournal {
	j := &runJournal{inputs: map[string][]byte{}, outputs: map[string]*pb.ActivationPayload{}}
	j.beginOverride = func(request *pb.BeginActivationRequest) *pb.BeginActivationResponse {
		id := activationID(request.GetProjectId(), request.GetRunId(), request.GetParentActivationId(), request.GetKind(), request.GetStableKey())
		if input, seen := j.inputs[id]; seen && !bytes.Equal(input, request.GetInputDigest()) {
			return &pb.BeginActivationResponse{Outcome: pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CONFLICT, ActivationId: id, Attempt: 1}
		}
		if output, done := j.outputs[id]; done {
			return &pb.BeginActivationResponse{Outcome: pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY, ActivationId: id, Attempt: 1, ReplayResult: output}
		}
		j.inputs[id] = request.GetInputDigest()
		j.ran = append(j.ran, request.GetStableKey())
		return nil
	}
	return j
}

func (j *runJournal) CompleteActivation(ctx context.Context, request *pb.CompleteActivationRequest) (*pb.CompleteActivationResponse, error) {
	j.outputs[request.GetActivationId()] = request.GetOutput()
	return j.recordingActivationWriter.CompleteActivation(ctx, request)
}

// replayRun runs work twice against one journal and requires the second run to
// return the same result without running anything again.
func replayRun(t *testing.T, work func(*Context) (string, error)) string {
	t.Helper()
	journal := newRunJournal()
	run := func() (string, error) {
		return work(newContext(context.Background(), newActivationTestContext(&recordingActivationWriter{}).invocation, journal, "project-1"))
	}
	first, err := run()
	if err != nil {
		t.Fatalf("first run: %v", err)
	}
	journal.ran = nil
	again, err := run()
	if err != nil || again != first {
		t.Fatalf("replay = %q, %v, want %q", again, err, first)
	}
	if len(journal.ran) != 0 {
		t.Fatalf("the replay ran %v again", journal.ran)
	}
	return first
}

// plannedModel calls the tools it is given in order, one per turn.
type plannedModel struct{ tools []string }

func (m plannedModel) Generate(_ context.Context, request GenerateRequest) (GenerateResponse, error) {
	var results []string
	for _, message := range request.Messages {
		if message.Role == MessageRoleTool {
			results = append(results, message.Content)
		}
	}
	if len(results) == len(m.tools) {
		return GenerateResponse{Content: strings.Join(results, ",")}, nil
	}
	id := intString(len(results))
	return GenerateResponse{ToolCalls: []ToolCall{{ID: "call-" + id, Name: m.tools[len(results)], Arguments: map[string]any{"message": "question " + id}}}}, nil
}

func TestAgentAsToolReplaysAFinishedRunWithoutRunningAnything(t *testing.T) {
	specialist, err := NewAgent("geo", WithAgentModel(&specialistModel{}))
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := NewAgent("coordinator",
		WithAgentModel(plannedModel{tools: []string{"ask_geo", "ask_geo", "ask_geo"}}),
		WithAgentTools(specialist.AsTool()))
	if err != nil {
		t.Fatal(err)
	}
	got := replayRun(t, func(ctx *Context) (string, error) {
		result, err := coordinator.Run(ctx, AgentInput{Message: "go"})
		return result.Response, err
	})
	if got != "Tokyo,Tokyo,Tokyo" {
		t.Fatalf("response = %q", got)
	}
}

func TestWorkAfterAReplayedStepKeepsItsKeys(t *testing.T) {
	model := &specialistModel{}
	ask := func(ctx *Context, question string) (string, error) {
		response, err := ctx.Generate(model, GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Content: question}}})
		return response.Content, err
	}
	replayRun(t, func(ctx *Context) (string, error) {
		if _, err := Step(ctx, "outer", func(inner *Context) (string, error) {
			if _, err := Step(inner, "fetch", func(*Context) (string, error) { return "inner", nil }); err != nil {
				return "", err
			}
			return ask(inner, "one")
		}); err != nil {
			return "", err
		}
		if _, err := Step(ctx, "fetch", func(*Context) (string, error) { return "first", nil }); err != nil {
			return "", err
		}
		if _, err := Step(ctx, "fetch", func(*Context) (string, error) { return "second", nil }); err != nil {
			return "", err
		}
		if _, err := ask(ctx, "two"); err != nil {
			return "", err
		}
		return ask(ctx, "three")
	})
}
