package agnt5

import (
	"encoding/json"
	"strings"
)

// Claude returns the thinking behind a tool call as opaque blocks and expects
// them back, unchanged and in place, with the call's result. Without them it
// starts each step having forgotten why it made the call. The blocks travel in
// the first tool call's Raw, which the agent loop already sends back, as the
// reply's ordered layout. sdk-core does the same for Python and TypeScript.

// keptThinkingKey is the Raw key that holds the layout.
const keptThinkingKey = "agnt5_thinking_layout"

// maxKeptReplyBytes keeps a recorded reply clear of the runtime's limit of
// 256 KiB, so thinking can't fail a run that worked without it.
const maxKeptReplyBytes = 224 << 10

// keepAnthropicThinking keeps a reply's thinking with its tool calls. Calls are
// named by ID, so their arguments aren't stored twice. A reply that used a tool
// Claude hosts keeps none: the loop doesn't send that tool's blocks back, and
// Claude refuses thinking that is missing them.
func keepAnthropicThinking(response *GenerateResponse, content any) {
	blocks, _ := content.([]any)
	if len(response.ToolCalls) == 0 {
		return
	}
	layout := make([]any, 0, len(blocks))
	hasThinking := false
	for _, raw := range blocks {
		block, _ := raw.(map[string]any)
		switch block["type"] {
		case "thinking", "redacted_thinking":
			hasThinking = true
			layout = append(layout, block)
		case "text":
			layout = append(layout, map[string]any{"type": "text", "text": block["text"]})
		case "tool_use":
			layout = append(layout, map[string]any{"type": "tool_use", "id": block["id"]})
		default:
			return
		}
	}
	if !hasThinking {
		return
	}
	first := &response.ToolCalls[0]
	without := first.Raw
	// Raw is the block in the response body, which Metadata also holds.
	first.Raw = cloneAnyMap(without)
	first.Raw[keptThinkingKey] = layout
	if encoded, err := json.Marshal(response); err != nil || len(encoded) > maxKeptReplyBytes {
		first.Raw = without
	}
}

func hasKeptThinking(calls []ToolCall) bool {
	return len(calls) > 0 && calls[0].Raw[keptThinkingKey] != nil
}

// callsWithoutThinking returns calls without the thinking they kept. The
// caller's calls are not changed.
func callsWithoutThinking(calls []ToolCall) []ToolCall {
	if !hasKeptThinking(calls) {
		return calls
	}
	out := cloneToolCalls(calls)
	delete(out[0].Raw, keptThinkingKey)
	return out
}

// messagesWithoutThinking returns messages without the thinking they kept, and
// whether they had any. The caller's messages are not changed.
func messagesWithoutThinking(messages []Message) ([]Message, bool) {
	var out []Message
	for i, message := range messages {
		if !hasKeptThinking(message.ToolCalls) {
			continue
		}
		if out == nil {
			out = append([]Message(nil), messages...)
		}
		out[i].ToolCalls = callsWithoutThinking(message.ToolCalls)
	}
	if out == nil {
		return messages, false
	}
	return out, true
}

// resultMessages is messages as an agent's result holds them. The size limit on
// kept thinking is per reply, so all of a loop's thinking together could make
// the result, or a parent's record of a child agent, too large to store.
func resultMessages(messages []Message) []Message {
	messages, _ = messagesWithoutThinking(cloneMessages(messages))
	return messages
}

// anthropicContentWithThinking is a reply's content with its thinking back in
// place. It reports false when the reply kept none or was edited since: Claude
// signs thinking for the reply it wrote.
func anthropicContentWithThinking(message Message) ([]map[string]any, bool) {
	if !hasKeptThinking(message.ToolCalls) {
		return nil, false
	}
	layout, _ := message.ToolCalls[0].Raw[keptThinkingKey].([]any)
	content := make([]map[string]any, 0, len(layout))
	var text strings.Builder
	used := 0
	for _, raw := range layout {
		block, _ := raw.(map[string]any)
		switch block["type"] {
		case "text":
			part, _ := block["text"].(string)
			text.WriteString(part)
			// Claude can write a blank text block but refuses one.
			if strings.TrimSpace(part) != "" {
				content = append(content, block)
			}
		case "tool_use":
			if used == len(message.ToolCalls) || message.ToolCalls[used].ID != block["id"] {
				return nil, false
			}
			content = append(content, anthropicToolUse(message.ToolCalls[used]))
			used++
		default:
			content = append(content, block)
		}
	}
	return content, used == len(message.ToolCalls) && text.String() == message.Text()
}

func anthropicToolUse(call ToolCall) map[string]any {
	return map[string]any{
		"type":  "tool_use",
		"id":    call.ID,
		"name":  call.Name,
		"input": call.Arguments,
	}
}
