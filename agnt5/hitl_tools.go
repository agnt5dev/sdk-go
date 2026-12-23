package agnt5

import (
	"context"
	"errors"
	"fmt"
)

// ErrToolCannotPause matches every ToolCannotPauseError with errors.Is.
var ErrToolCannotPause = errors.New("agnt5: tool cannot pause here")

// ToolCannotPauseError reports a tool that tried to wait for a person where
// the run cannot pause. It fails the run: handed to the model as a tool error,
// the model would carry on as if the person had been asked.
type ToolCannotPauseError struct {
	ToolName string
	Message  string
}

func (e *ToolCannotPauseError) Error() string { return "agnt5: " + e.Message }

func (e *ToolCannotPauseError) Is(target error) bool { return target == ErrToolCannotPause }

// Retryable is false: the tool fails the same way on every attempt.
func (e *ToolCannotPauseError) Retryable() bool { return false }

// toolCannotPauseCode records a ToolCannotPauseError in the journal, so a
// retried run fails the same way instead of reading an unknown outcome.
const toolCannotPauseCode = "TOOL_CANNOT_PAUSE"

func durableToolCannotPause(toolName string) *ToolCannotPauseError {
	return &ToolCannotPauseError{
		ToolName: toolName,
		Message: fmt.Sprintf("tool %q asked for user input inside a durable tool call, which cannot pause. "+
			"Create the tool with WithoutDurableToolActivation, or use AskUserTool or RequestApprovalTool", toolName),
	}
}

func delegatedAgentCannotPause(agentName string) *ToolCannotPauseError {
	return &ToolCannotPauseError{
		Message: fmt.Sprintf("agent %q asked for user input while another agent was running it, through a handoff or AsTool, and cannot pause there. "+
			"Give the tool that asks to the agent the workflow runs", agentName),
	}
}

// AskUserTool returns a tool an agent can use to ask the user a question and
// wait for a text answer. The run pauses until the question is answered, and
// the model gets the answer as the tool's result.
//
// The agent must be run from a workflow handler, between steps.
func AskUserTool() Tool {
	return Tool{
		Name:        "ask_user",
		Description: "Ask the user a question and wait for their text response",
		Schema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"question": map[string]any{"type": "string", "description": "Question to ask the user"},
			},
			"required": []string{"question"},
		},
		Metadata:                 map[string]any{},
		RecoveryPolicy:           RecoveryPolicyUnknownOutcome,
		DisableDurableActivation: true,
		Handler: func(ctx context.Context, input map[string]any) (any, error) {
			question, err := requiredToolText(input, "question")
			if err != nil {
				return nil, err
			}
			return askFromTool(ctx, "ask_user", UserInputRequest{Prompt: question, Type: HITLText})
		},
	}
}

// RequestApprovalTool returns a tool an agent can use to ask the user to
// approve an action. The run pauses until the user decides, and the model gets
// "approve" or "reject" as the tool's result.
//
// The agent must be run from a workflow handler, between steps.
func RequestApprovalTool() Tool {
	return Tool{
		Name:        "request_approval",
		Description: "Request user approval for an action before proceeding",
		Schema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"action":  map[string]any{"type": "string", "description": "The action requiring approval"},
				"details": map[string]any{"type": "string", "description": "Additional details about the action"},
			},
			"required": []string{"action"},
		},
		Metadata:                 map[string]any{},
		RecoveryPolicy:           RecoveryPolicyUnknownOutcome,
		DisableDurableActivation: true,
		Handler: func(ctx context.Context, input map[string]any) (any, error) {
			action, err := requiredToolText(input, "action")
			if err != nil {
				return nil, err
			}
			prompt := "Action: " + action
			if details, _ := input["details"].(string); details != "" {
				prompt += "\n\nDetails:\n" + details
			}
			return askFromTool(ctx, "request_approval", UserInputRequest{
				Prompt: prompt + "\n\nDo you approve?",
				Type:   HITLApproval,
				Options: []HITLOption{
					{Label: "Approve", Value: "approve"},
					{Label: "Reject", Value: "reject"},
				},
			})
		},
	}
}

func requiredToolText(input map[string]any, key string) (string, error) {
	text, _ := input[key].(string)
	if text == "" {
		return "", fmt.Errorf("agnt5: %q must be a non-empty string", key)
	}
	return text, nil
}

func askFromTool(ctx context.Context, toolName string, request UserInputRequest) (any, error) {
	c, ok := ctx.(*Context)
	if !ok || c.ComponentType() != ComponentTypeWorkflow {
		return nil, &ToolCannotPauseError{
			ToolName: toolName,
			Message:  fmt.Sprintf("tool %q pauses the run for a person, which only a workflow can do. Run the agent from a workflow", toolName),
		}
	}
	// An open activation around the pause would still be open when the run
	// resumes, and the resumed run would wait on it.
	if _, inside := c.Activation(); inside && c.cannotPause == nil {
		return nil, &ToolCannotPauseError{
			ToolName: toolName,
			Message:  fmt.Sprintf("tool %q pauses the run for a person, which cannot happen inside a step. Run the agent from the workflow body, between steps", toolName),
		}
	}
	answer, err := c.AskUser(request)
	if err != nil {
		return nil, err
	}
	return answer, nil
}
