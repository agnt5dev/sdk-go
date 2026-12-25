package agnt5

import (
	"context"
	"fmt"
	"strings"
)

// AsTool returns a tool that hands a task to this agent and gives the calling
// agent its response, so a coordinator can consult a specialist and carry on:
//
//	coordinator, err := agnt5.NewAgent("coordinator",
//		agnt5.WithAgentModel(model),
//		agnt5.WithAgentTools(historian.AsTool(), mathematician.AsTool()),
//	)
//
// Use a Handoff instead when the other agent should take over and answer.
//
// The tool is named "ask_" and the agent's name, with any character a model
// provider doesn't accept in a tool name replaced by "_". It takes one required
// argument, "message". Its description is the agent's instructions; set a
// shorter one, saying what to ask the agent for, with WithToolDescription.
//
// The agent runs inside the caller's run. With durable activations it is
// recorded as a child agent, so a resumed run replays its response instead of
// running it again. Its own tools can't pause the run for a person.
func (a *Agent) AsTool(opts ...ToolOption) Tool {
	description := a.Instructions
	if strings.TrimSpace(description) == "" {
		description = fmt.Sprintf("Ask the %s agent for help", a.Name)
	}
	tool := Tool{
		Name:        agentToolName(a.Name),
		Description: description,
		Schema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"message": map[string]any{"type": "string", "description": "The task or question for this agent"},
			},
			"required": []string{"message"},
		},
		Metadata:       map[string]any{},
		RecoveryPolicy: RecoveryPolicyDurableSteps,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&tool)
		}
	}
	// The child agent's own record makes the call durable.
	tool.DisableDurableActivation = true
	tool.agent = a
	tool.Handler = func(ctx context.Context, input map[string]any) (any, error) {
		message, err := requiredToolText(input, "message")
		if err != nil {
			return nil, err
		}
		c, ok := ctx.(*Context)
		if !ok {
			c = newContext(ctx, Invocation{ID: a.Name, RunID: a.Name, ComponentName: a.Name, ComponentType: ComponentTypeAgent}, nil, "")
		}
		result, err := runChildAgent(c, a, AgentInput{Message: message}, ChildJoinPolicyRequired, true)
		if err != nil {
			return nil, err
		}
		return result.Response, nil
	}
	return tool
}

func agentToolName(agentName string) string {
	return "ask_" + strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
			return r
		}
		return '_'
	}, strings.TrimSpace(agentName))
}
