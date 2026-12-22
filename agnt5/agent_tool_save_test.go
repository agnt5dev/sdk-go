package agnt5

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// lostReplyJournal records activations as the runtime does, and can lose its
// reply about a tool call after recording it.
type lostReplyJournal struct {
	recordingActivationWriter
	lose    string // "begin", "complete" or "fail"
	inputs  map[string][]byte
	outputs map[string]*pb.ActivationPayload
	failed  map[string]bool
	tools   map[string]bool
}

func newLostReplyJournal(lose string) *lostReplyJournal {
	return &lostReplyJournal{
		lose:    lose,
		inputs:  map[string][]byte{},
		outputs: map[string]*pb.ActivationPayload{},
		failed:  map[string]bool{},
		tools:   map[string]bool{},
	}
}

func (j *lostReplyJournal) lost(phase, id string) error {
	if j.lose != phase || !j.tools[id] {
		return nil
	}
	return newActivationError(ActivationErrorUnknownOutcome, phase+" reply lost", id, 1, nil)
}

func (j *lostReplyJournal) BeginActivation(_ context.Context, request *pb.BeginActivationRequest) (*pb.BeginActivationResponse, error) {
	id := activationID(request.GetProjectId(), request.GetRunId(), request.GetParentActivationId(), request.GetKind(), request.GetStableKey())
	j.tools[id] = request.GetKind() == pb.ActivationKind_ACTIVATION_KIND_TOOL
	response := &pb.BeginActivationResponse{ActivationId: id, Attempt: 1, FenceToken: []byte("fence")}
	input, seen := j.inputs[id]
	j.inputs[id] = request.GetInputDigest()
	switch {
	case seen && !bytes.Equal(input, request.GetInputDigest()):
		response.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CONFLICT
	case j.outputs[id] != nil:
		response.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY
		response.ReplayResult = j.outputs[id]
	case j.failed[id]:
		response.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_UNKNOWN_OUTCOME
	default:
		response.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE
	}
	if err := j.lost("begin", id); err != nil {
		return nil, err
	}
	return response, nil
}

func (j *lostReplyJournal) CompleteActivation(ctx context.Context, request *pb.CompleteActivationRequest) (*pb.CompleteActivationResponse, error) {
	j.outputs[request.GetActivationId()] = request.GetOutput()
	if err := j.lost("complete", request.GetActivationId()); err != nil {
		return nil, err
	}
	return j.recordingActivationWriter.CompleteActivation(ctx, request)
}

func (j *lostReplyJournal) FailActivation(ctx context.Context, request *pb.FailActivationRequest) (*pb.FailActivationResponse, error) {
	j.failed[request.GetActivationId()] = true
	if err := j.lost("fail", request.GetActivationId()); err != nil {
		return nil, err
	}
	return j.recordingActivationWriter.FailActivation(ctx, request)
}

// chargeOnceModel calls the charge tool once, then answers with what the tool
// returned. It keeps every tool message it was given.
type chargeOnceModel struct{ told []string }

func (m *chargeOnceModel) Generate(_ context.Context, request GenerateRequest) (GenerateResponse, error) {
	last := request.Messages[len(request.Messages)-1]
	if last.Role == MessageRoleTool {
		m.told = append(m.told, last.Content)
		return GenerateResponse{Content: last.Content}, nil
	}
	return GenerateResponse{ToolCalls: []ToolCall{{ID: "call-1", Name: "charge"}}}, nil
}

func TestAgentStopsWhenAToolCallCannotBeRecorded(t *testing.T) {
	for _, test := range []struct {
		lose    string
		toolErr error
		want    string // what the resumed run tells the model
	}{
		{lose: "begin", want: "charged"},
		{lose: "complete", want: "charged"},
		{lose: "fail", toolErr: errors.New("card declined"), want: "Error: "},
	} {
		t.Run(test.lose, func(t *testing.T) {
			calls := 0
			tool, err := NewTool("charge", func(context.Context, map[string]any) (any, error) {
				calls++
				return "charged", test.toolErr
			})
			if err != nil {
				t.Fatal(err)
			}
			model := &chargeOnceModel{}
			agent, err := NewAgent("cashier", WithAgentModel(model), WithAgentTools(tool))
			if err != nil {
				t.Fatal(err)
			}
			journal := newLostReplyJournal(test.lose)
			run := func() (AgentResult, error) {
				ctx := newContext(context.Background(), newActivationTestContext(&recordingActivationWriter{}).invocation, journal, "project-1")
				return agent.Run(ctx, AgentInput{Message: "charge the card"})
			}

			_, err = run()
			if len(model.told) != 0 {
				t.Errorf("the model was told %q about a call whose record is unknown", model.told)
			}
			if !errors.Is(err, ErrActivationUnknownOutcome) {
				t.Errorf("first run returned %v, want the recording error", err)
			}

			journal.lose = ""
			result, err := run()
			if err != nil {
				t.Fatalf("resumed run: %v", err)
			}
			if !strings.HasPrefix(result.Response, test.want) {
				t.Errorf("resumed run answered %q, want %q", result.Response, test.want)
			}
			if calls != 1 {
				t.Errorf("the tool ran %d times", calls)
			}
		})
	}
}

func TestAgentStillTellsTheModelAboutARecordedToolFailure(t *testing.T) {
	tool, err := NewTool("charge", func(context.Context, map[string]any) (any, error) {
		return nil, errors.New("card declined")
	})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := NewAgent("cashier", WithAgentModel(&chargeOnceModel{}), WithAgentTools(tool))
	if err != nil {
		t.Fatal(err)
	}
	result, err := agent.Run(newActivationTestContext(&recordingActivationWriter{}), AgentInput{Message: "charge the card"})
	if err != nil {
		t.Fatal(err)
	}
	if result.Response != "Error: card declined" {
		t.Fatalf("the model was told %q", result.Response)
	}
}

func TestAgentStopsWhenTheRuntimeWithholdsAToolCall(t *testing.T) {
	for _, test := range []struct {
		outcome pb.BeginActivationOutcome
		want    error // nil when the model is told instead
	}{
		{pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_WAIT, ErrActivationContended},
		{pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CONFLICT, ErrNondeterministicReplay},
		{pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CANCELLED, ErrActivationCancelled},
		{pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_UNKNOWN_OUTCOME, nil},
	} {
		t.Run(test.outcome.String(), func(t *testing.T) {
			tool, err := NewTool("charge", func(context.Context, map[string]any) (any, error) {
				t.Error("the tool ran")
				return nil, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			model := &chargeOnceModel{}
			agent, err := NewAgent("cashier", WithAgentModel(model), WithAgentTools(tool))
			if err != nil {
				t.Fatal(err)
			}
			writer := &recordingActivationWriter{beginOverride: func(request *pb.BeginActivationRequest) *pb.BeginActivationResponse {
				if request.GetKind() != pb.ActivationKind_ACTIVATION_KIND_TOOL {
					return nil
				}
				return &pb.BeginActivationResponse{
					Outcome:      test.outcome,
					ActivationId: activationID(request.GetProjectId(), request.GetRunId(), request.GetParentActivationId(), request.GetKind(), request.GetStableKey()),
					Attempt:      1,
				}
			}}
			_, err = agent.Run(newActivationTestContext(writer), AgentInput{Message: "charge the card"})
			if !errors.Is(err, test.want) {
				t.Fatalf("run returned %v, want %v", err, test.want)
			}
			if told := len(model.told) > 0; told != (test.want == nil) {
				t.Fatalf("the model was told %q", model.told)
			}
		})
	}
}
