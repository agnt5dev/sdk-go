package agnt5

import (
	"context"
	"errors"
	"testing"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// lostChildJournal is a lostReplyJournal that loses replies about child agents
// instead of tools, and replays a child's final failure as the runtime does.
type lostChildJournal struct {
	*lostReplyJournal
	failures map[string]*pb.FailActivationRequest
}

func (j *lostChildJournal) BeginActivation(ctx context.Context, request *pb.BeginActivationRequest) (*pb.BeginActivationResponse, error) {
	lose := j.lose
	j.lose = ""
	response, err := j.lostReplyJournal.BeginActivation(ctx, request)
	j.lose = lose
	if err != nil {
		return nil, err
	}
	id := response.GetActivationId()
	j.tools[id] = request.GetKind() == pb.ActivationKind_ACTIVATION_KIND_CHILD
	if failure := j.failures[id]; failure != nil && j.outputs[id] == nil {
		if failure.GetRetryable() {
			response.Outcome = pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE
		} else {
			response.UnknownOutcome = &pb.ActivationUnknownOutcomeReceipt{ErrorCode: failure.GetErrorCode(), ErrorData: failure.GetErrorData()}
		}
	}
	return response, j.lost("begin", id)
}

func (j *lostChildJournal) FailActivation(ctx context.Context, request *pb.FailActivationRequest) (*pb.FailActivationResponse, error) {
	j.failures[request.GetActivationId()] = request
	return j.lostReplyJournal.FailActivation(ctx, request)
}

// consultOnceModel asks the specialist once, then answers with what it said.
type consultOnceModel struct{ told []string }

func (m *consultOnceModel) Generate(_ context.Context, request GenerateRequest) (GenerateResponse, error) {
	last := request.Messages[len(request.Messages)-1]
	if last.Role == MessageRoleTool {
		m.told = append(m.told, last.Content)
		return GenerateResponse{Content: last.Content}, nil
	}
	return GenerateResponse{ToolCalls: []ToolCall{{ID: "call-1", Name: "ask_geo", Arguments: map[string]any{"message": "Capital of Japan?"}}}}, nil
}

func TestCoordinatorStopsWhenASpecialistCannotBeRecorded(t *testing.T) {
	for _, test := range []struct {
		lose string
		err  error
		want string // what the resumed run tells the model
	}{
		{lose: "begin", want: "Tokyo"},
		{lose: "complete", want: "Tokyo"},
		{lose: "fail", err: errors.New("model is down"), want: "Error: model is down"},
	} {
		t.Run(test.lose, func(t *testing.T) {
			specialistLM := &specialistModel{err: test.err}
			specialist, err := NewAgent("geo", WithAgentModel(specialistLM))
			if err != nil {
				t.Fatal(err)
			}
			model := &consultOnceModel{}
			coordinator, err := NewAgent("coordinator", WithAgentModel(model), WithAgentTools(specialist.AsTool()))
			if err != nil {
				t.Fatal(err)
			}
			journal := &lostChildJournal{newLostReplyJournal(test.lose), map[string]*pb.FailActivationRequest{}}
			run := func() (AgentResult, error) {
				ctx := newContext(context.Background(), newActivationTestContext(&recordingActivationWriter{}).invocation, journal, "project-1")
				return coordinator.Run(ctx, AgentInput{Message: "go"})
			}

			_, err = run()
			if len(model.told) != 0 {
				t.Errorf("the model was told %q about a specialist whose record is unknown", model.told)
			}
			if !errors.Is(err, ErrActivationUnknownOutcome) {
				t.Errorf("first run returned %v, want the recording error", err)
			}

			journal.lose = ""
			result, err := run()
			if err != nil || result.Response != test.want {
				t.Fatalf("resumed run = %q, %v, want %q", result.Response, err, test.want)
			}
			if len(specialistLM.asked) != 1 {
				t.Errorf("the specialist was asked %d times", len(specialistLM.asked))
			}
		})
	}
}

func TestCoordinatorStopsWhenTheRuntimeWithholdsASpecialist(t *testing.T) {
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
			specialistLM := &specialistModel{}
			specialist, err := NewAgent("geo", WithAgentModel(specialistLM))
			if err != nil {
				t.Fatal(err)
			}
			model := &consultOnceModel{}
			coordinator, err := NewAgent("coordinator", WithAgentModel(model), WithAgentTools(specialist.AsTool()))
			if err != nil {
				t.Fatal(err)
			}
			writer := &recordingActivationWriter{beginOverride: func(request *pb.BeginActivationRequest) *pb.BeginActivationResponse {
				if request.GetKind() != pb.ActivationKind_ACTIVATION_KIND_CHILD {
					return nil
				}
				return &pb.BeginActivationResponse{
					Outcome:      test.outcome,
					ActivationId: activationID(request.GetProjectId(), request.GetRunId(), request.GetParentActivationId(), request.GetKind(), request.GetStableKey()),
					Attempt:      1,
				}
			}}
			_, err = coordinator.Run(newActivationTestContext(writer), AgentInput{Message: "go"})
			if !errors.Is(err, test.want) {
				t.Fatalf("run returned %v, want %v", err, test.want)
			}
			if told := len(model.told) > 0; told != (test.want == nil) {
				t.Fatalf("the model was told %q", model.told)
			}
			if len(specialistLM.asked) != 0 {
				t.Fatal("the specialist ran")
			}
		})
	}
}

// A specialist that stops because its own tool call can't be confirmed hasn't
// failed for good: the resumed run must pick it up again and finish it.
func TestASpecialistStoppedByALostToolReplyFinishesOnResume(t *testing.T) {
	calls := 0
	tool, err := NewTool("charge", func(context.Context, map[string]any) (any, error) {
		calls++
		return "charged", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	specialist, err := NewAgent("geo", WithAgentModel(&chargeOnceModel{}), WithAgentTools(tool))
	if err != nil {
		t.Fatal(err)
	}
	model := &consultOnceModel{}
	coordinator, err := NewAgent("coordinator", WithAgentModel(model), WithAgentTools(specialist.AsTool()))
	if err != nil {
		t.Fatal(err)
	}
	journal := &lostToolJournal{lostChildJournal{newLostReplyJournal("complete"), map[string]*pb.FailActivationRequest{}}}
	run := func() (AgentResult, error) {
		ctx := newContext(context.Background(), newActivationTestContext(&recordingActivationWriter{}).invocation, journal, "project-1")
		return coordinator.Run(ctx, AgentInput{Message: "go"})
	}
	if _, err := run(); !errors.Is(err, ErrActivationUnknownOutcome) || len(model.told) != 0 {
		t.Fatalf("first run returned %v, the model was told %q", err, model.told)
	}
	journal.lose = ""
	result, err := run()
	if err != nil || result.Response != "charged" || calls != 1 {
		t.Fatalf("resumed run = %q, %v, the tool ran %d times", result.Response, err, calls)
	}
}

// lostToolJournal loses replies about tools rather than child agents.
type lostToolJournal struct{ lostChildJournal }

func (j *lostToolJournal) BeginActivation(ctx context.Context, request *pb.BeginActivationRequest) (*pb.BeginActivationResponse, error) {
	response, err := j.lostChildJournal.BeginActivation(ctx, request)
	if err == nil {
		j.tools[response.GetActivationId()] = request.GetKind() == pb.ActivationKind_ACTIVATION_KIND_TOOL
	}
	return response, err
}
