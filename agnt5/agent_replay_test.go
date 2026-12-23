package agnt5

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// replayJournal answers activations as the runtime does: a settled one is
// replayed, and one begun again with another input is a conflict.
type replayJournal struct {
	recordingActivationWriter
	journalMu sync.Mutex
	inputs    map[string][]byte
	outputs   map[string]*pb.ActivationPayload
	failures  map[string]*pb.FailActivationRequest
}

func newReplayJournal() *replayJournal {
	j := &replayJournal{
		inputs:   map[string][]byte{},
		outputs:  map[string]*pb.ActivationPayload{},
		failures: map[string]*pb.FailActivationRequest{},
	}
	j.beginOverride = func(request *pb.BeginActivationRequest) *pb.BeginActivationResponse {
		j.journalMu.Lock()
		defer j.journalMu.Unlock()
		id := activationID(request.GetProjectId(), request.GetRunId(), request.GetParentActivationId(), request.GetKind(), request.GetStableKey())
		response := &pb.BeginActivationResponse{ActivationId: id, Attempt: 1}
		input, seen := j.inputs[id]
		if !seen {
			j.inputs[id] = request.GetInputDigest()
			return nil
		}
		if !bytes.Equal(input, request.GetInputDigest()) {
			response.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CONFLICT
			return response
		}
		if output, ok := j.outputs[id]; ok {
			response.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY
			response.ReplayResult = output
			return response
		}
		if failure, ok := j.failures[id]; ok && !failure.GetRetryable() {
			response.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_UNKNOWN_OUTCOME
			response.UnknownOutcome = &pb.ActivationUnknownOutcomeReceipt{ErrorCode: failure.GetErrorCode(), ErrorData: failure.GetErrorData()}
			return response
		}
		return nil
	}
	return j
}

func (j *replayJournal) CompleteActivation(ctx context.Context, request *pb.CompleteActivationRequest) (*pb.CompleteActivationResponse, error) {
	j.journalMu.Lock()
	j.outputs[request.GetActivationId()] = request.GetOutput()
	j.journalMu.Unlock()
	return j.recordingActivationWriter.CompleteActivation(ctx, request)
}

func (j *replayJournal) FailActivation(ctx context.Context, request *pb.FailActivationRequest) (*pb.FailActivationResponse, error) {
	j.journalMu.Lock()
	j.failures[request.GetActivationId()] = request
	j.journalMu.Unlock()
	return j.recordingActivationWriter.FailActivation(ctx, request)
}

// toolOnceModel calls the tool once, then answers with what it was given.
type toolOnceModel struct{}

func (toolOnceModel) Generate(_ context.Context, request GenerateRequest) (GenerateResponse, error) {
	last := request.Messages[len(request.Messages)-1]
	if last.Role == MessageRoleTool {
		return GenerateResponse{Content: last.Content}, nil
	}
	return GenerateResponse{ToolCalls: []ToolCall{{ID: "call-1", Name: "lookup"}}}, nil
}

type namedText string

func TestAgentReplaysEachToolOutcomeToTheModelUnchanged(t *testing.T) {
	type person struct {
		Name string `json:"name"`
		City string `json:"city"`
	}
	when := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
	for _, test := range []struct {
		name   string
		output any
		err    error
		policy RecoveryPolicy
		want   string
	}{
		{name: "struct", output: person{"Ada", "London"}, want: `{"name":"Ada","city":"London"}`},
		{name: "large integer", output: map[string]any{"id": int64(1797468050484606191)}, want: `{"id":1797468050484606191}`},
		{name: "string", output: "plain <text>", want: "plain <text>"},
		{name: "named string", output: namedText("plain"), want: "plain"},
		{name: "time", output: when, want: "2026-12-16T00:00:00Z"},
		{name: "raw JSON", output: json.RawMessage(`{"b": 1, "a": 2}`), want: `{"b":1,"a":2}`},
		{name: "escaped", output: map[string]any{"q": "a<b"}, want: "{\"q\":\"a\\u003cb\"}"},
		{name: "nil", output: nil, want: "null"},
		{name: "error", err: errors.New("card declined"), want: "Error: card declined"},
		{name: "error of a retryable tool", err: errors.New("card declined"), policy: RecoveryPolicyIdempotentRetry, want: "Error: card declined"},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			tool, err := NewTool("lookup", func(context.Context, map[string]any) (any, error) {
				calls++
				return test.output, test.err
			}, func(tool *Tool) {
				if test.policy != "" {
					tool.RecoveryPolicy = test.policy
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			agent, err := NewAgent("looker", WithAgentModel(toolOnceModel{}), WithAgentTools(tool))
			if err != nil {
				t.Fatal(err)
			}
			journal := newReplayJournal()
			for _, pass := range []string{"first", "resumed"} {
				ctx := newContext(context.Background(), newActivationTestContext(&recordingActivationWriter{}).invocation, journal, "project-1")
				result, err := agent.Run(ctx, AgentInput{Message: "go"})
				if err != nil {
					t.Fatalf("%s run: %v", pass, err)
				}
				if result.Response != test.want {
					t.Fatalf("%s run gave the model %q, want %q", pass, result.Response, test.want)
				}
			}
			if calls != 1 {
				t.Fatalf("the tool ran %d times", calls)
			}
		})
	}
}

func TestAgentToolLostMidCallKeepsAnUnknownOutcome(t *testing.T) {
	for _, receipt := range []*pb.ActivationUnknownOutcomeReceipt{
		nil,
		{ErrorCode: "WORKER_LOST", ErrorData: inlineActivationPayload([]byte(`{"message":"worker lost"}`))},
		{ErrorCode: toolFailedCode},
		{ErrorCode: toolFailedCode, ErrorData: inlineActivationPayload([]byte(`{}`))},
	} {
		if err := recordedToolFailure(&pb.BeginActivationResponse{UnknownOutcome: receipt}); err != nil {
			t.Fatalf("receipt %v replayed as %v", receipt, err)
		}
	}
}
