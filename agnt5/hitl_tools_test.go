package agnt5

import (
	"context"
	"errors"
	"slices"
	"testing"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// oneToolModel calls one tool, then answers with that tool's result.
type oneToolModel struct {
	tool string
	args map[string]any
}

func (m oneToolModel) Generate(_ context.Context, request GenerateRequest) (GenerateResponse, error) {
	last := request.Messages[len(request.Messages)-1]
	if last.Role == MessageRoleTool {
		return GenerateResponse{Content: "got " + last.Content}, nil
	}
	return GenerateResponse{ToolCalls: []ToolCall{{ID: "call-1", Name: m.tool, Arguments: m.args}}}, nil
}

func pausingAgent(t *testing.T, tool Tool, args map[string]any) *Agent {
	t.Helper()
	agent, err := NewAgent("asker", WithAgentModel(oneToolModel{tool: tool.Name, args: args}), WithAgentTools(tool))
	if err != nil {
		t.Fatal(err)
	}
	return agent
}

func askingTool(t *testing.T, opts ...ToolOption) Tool {
	t.Helper()
	tool, err := NewTool("custom_ask", func(ctx context.Context, _ map[string]any) (any, error) {
		return ctx.(*Context).AskUser(UserInputRequest{Prompt: "Color?"})
	}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return tool
}

func TestHITLToolsPauseAndResumeWithTheAnswer(t *testing.T) {
	for _, test := range []struct {
		name   string
		tool   Tool
		args   map[string]any
		prompt string
		answer string
	}{
		{"ask", AskUserTool(), map[string]any{"question": "Color?"}, "Color?", "blue"},
		{"approve", RequestApprovalTool(), map[string]any{"action": "Delete it", "details": "One file"}, "Action: Delete it\n\nDetails:\nOne file\n\nDo you approve?", "reject"},
		{"custom", askingTool(t, WithoutDurableToolActivation()), nil, "Color?", "blue"},
	} {
		t.Run(test.name, func(t *testing.T) {
			writer := &recordingActivationWriter{}
			ctx := newActivationTestContext(writer)
			agent := pausingAgent(t, test.tool, test.args)
			_, err := agent.Run(ctx, AgentInput{Message: "go"})
			var waiting *WaitingForUserInputError
			if !errors.As(err, &waiting) || waiting.Request.Prompt != test.prompt {
				t.Fatalf("error = %#v", err)
			}
			types := eventTypes(ctx.Events())
			if types[len(types)-1] != "workflow.paused" || slices.Contains(types, "tool_call.failed") {
				t.Fatalf("events = %v", types)
			}
			if len(writer.failRequests) != 0 {
				t.Fatalf("a pause recorded %d failures", len(writer.failRequests))
			}
			for _, begin := range writer.beginRequests {
				if begin.GetKind() == pb.ActivationKind_ACTIVATION_KIND_TOOL {
					t.Fatal("a pausing tool began a durable tool call")
				}
			}

			resumed := newActivationTestContext(&recordingActivationWriter{})
			resumed.invocation.Metadata["pause_index"] = "0"
			resumed.invocation.Metadata["user_response"] = test.answer
			resumed.loadReplayMetadata(resumed.invocation.Metadata)
			result, err := agent.Run(resumed, AgentInput{Message: "go"})
			if err != nil || result.Response != "got "+test.answer {
				t.Fatalf("resumed = %q, %v", result.Response, err)
			}
		})
	}
}

func TestDurableToolThatAsksFailsTheRunWithoutAsking(t *testing.T) {
	writer := &recordingActivationWriter{}
	ctx := newActivationTestContext(writer)
	tool := askingTool(t, WithToolRecoveryPolicy(RecoveryPolicyIdempotentRetry))

	_, err := pausingAgent(t, tool, nil).Run(ctx, AgentInput{Message: "go"})
	var cannot *ToolCannotPauseError
	if !errors.As(err, &cannot) || cannot.ToolName != "custom_ask" || IsWaitingForUserInput(err) {
		t.Fatalf("error = %#v", err)
	}
	types := eventTypes(ctx.Events())
	if slices.Contains(types, "approval.requested") || slices.Contains(types, "workflow.paused") {
		t.Fatalf("a refused pause was announced: %v", types)
	}
	if !slices.Contains(types, "agent.failed") {
		t.Fatalf("events = %v", types)
	}
	if len(writer.failRequests) != 1 || writer.failRequests[0].GetErrorCode() != toolCannotPauseCode || writer.failRequests[0].GetRetryable() {
		t.Fatalf("failures = %v", writer.failRequests)
	}
}

func TestDurableToolThatAskedFailsTheSameWayWhenTheRunIsRetried(t *testing.T) {
	writer := &recordingActivationWriter{}
	writer.beginOverride = func(request *pb.BeginActivationRequest) *pb.BeginActivationResponse {
		if request.GetKind() != pb.ActivationKind_ACTIVATION_KIND_TOOL {
			return nil
		}
		return &pb.BeginActivationResponse{
			Outcome:        pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_UNKNOWN_OUTCOME,
			ActivationId:   activationID(request.GetProjectId(), request.GetRunId(), request.GetParentActivationId(), request.GetKind(), request.GetStableKey()),
			Attempt:        1,
			UnknownOutcome: &pb.ActivationUnknownOutcomeReceipt{ErrorCode: toolCannotPauseCode},
		}
	}
	_, err := pausingAgent(t, askingTool(t), nil).Run(newActivationTestContext(writer), AgentInput{Message: "go"})
	if !errors.Is(err, ErrToolCannotPause) {
		t.Fatalf("error = %v", err)
	}
}

func TestHITLToolsRefuseWhereTheRunCannotPause(t *testing.T) {
	agent := pausingAgent(t, AskUserTool(), map[string]any{"question": "Color?"})

	t.Run("step", func(t *testing.T) {
		ctx := newActivationTestContext(&recordingActivationWriter{})
		_, err := Step(ctx, "ask", func(step *Context) (AgentResult, error) {
			return agent.Run(step, AgentInput{Message: "go"})
		})
		if !errors.Is(err, ErrToolCannotPause) {
			t.Fatalf("error = %v", err)
		}
	})
	t.Run("outside a workflow", func(t *testing.T) {
		ctx := newActivationTestContext(&recordingActivationWriter{})
		ctx.invocation.ComponentType = ComponentTypeAgent
		if _, err := agent.Run(ctx, AgentInput{Message: "go"}); !errors.Is(err, ErrToolCannotPause) {
			t.Fatalf("error = %v", err)
		}
	})
	t.Run("handoff", func(t *testing.T) {
		ctx := newActivationTestContext(&recordingActivationWriter{})
		router, err := NewAgent("router",
			WithAgentModel(oneToolModel{tool: "transfer_to_asker"}),
			WithAgentHandoffs(Handoff{Agent: agent, JoinPolicy: ChildJoinPolicyRequired}))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := router.Run(ctx, AgentInput{Message: "go"}); !errors.Is(err, ErrToolCannotPause) {
			t.Fatalf("error = %v", err)
		}
	})
}
