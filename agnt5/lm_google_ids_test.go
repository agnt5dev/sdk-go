package agnt5

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// geminiWithoutIDs asks for job_status once per job, one call a turn, and never
// sends a tool-call ID.
func geminiWithoutIDs(jobs ...string) *GoogleModel {
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		part := `{"text":"done"}`
		if turn := strings.Count(string(body), `"functionResponse"`); turn < len(jobs) {
			part = fmt.Sprintf(`{"functionCall":{"name":"job_status","args":{"job":%q}}}`, jobs[turn])
		}
		return jsonResponse(req, http.StatusOK, `{"candidates":[{"finishReason":"STOP","content":{"parts":[`+part+`]}}]}`), nil
	})}
	return NewGoogleModel(GoogleConfig{BaseURL: "http://provider.test", APIKey: "key", Model: "gemini-test", HTTPClient: client})
}

// keyedJournal answers a repeated key as the runtime does: it replays the
// recorded output, or reports a conflict when the input differs.
type keyedJournal struct {
	recordingActivationWriter
	inputs  map[string][]byte
	outputs map[string]*pb.ActivationPayload
}

func newKeyedJournal() *keyedJournal {
	j := &keyedJournal{inputs: map[string][]byte{}, outputs: map[string]*pb.ActivationPayload{}}
	j.beginOverride = func(request *pb.BeginActivationRequest) *pb.BeginActivationResponse {
		id := activationID(request.GetProjectId(), request.GetRunId(), request.GetParentActivationId(), request.GetKind(), request.GetStableKey())
		if input, seen := j.inputs[id]; seen && !bytes.Equal(input, request.GetInputDigest()) {
			return &pb.BeginActivationResponse{Outcome: pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CONFLICT, ActivationId: id, Attempt: 1}
		}
		if output, done := j.outputs[id]; done {
			return &pb.BeginActivationResponse{Outcome: pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY, ActivationId: id, Attempt: 1, ReplayResult: output}
		}
		j.inputs[id] = request.GetInputDigest()
		return nil
	}
	return j
}

func (j *keyedJournal) CompleteActivation(ctx context.Context, request *pb.CompleteActivationRequest) (*pb.CompleteActivationResponse, error) {
	j.outputs[request.GetActivationId()] = request.GetOutput()
	return j.recordingActivationWriter.CompleteActivation(ctx, request)
}

func TestGeminiToolCallsWithoutIDsEachRunOnce(t *testing.T) {
	for _, test := range []struct {
		name   string
		agents [][]string // the jobs each agent in the workflow asks about
		want   []any
	}{
		{"same arguments on two turns", [][]string{{"a", "a"}}, []any{"a #1", "a #2"}},
		{"different arguments on two turns", [][]string{{"a", "b"}}, []any{"a #1", "b #2"}},
		{"two agents, same arguments", [][]string{{"a"}, {"a"}}, []any{"a #1", "a #2"}},
		{"two agents, different arguments", [][]string{{"a"}, {"b"}}, []any{"a #1", "b #2"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ran := 0
			tool, err := NewTool("job_status", func(_ context.Context, input map[string]any) (any, error) {
				ran++
				return fmt.Sprintf("%v #%d", input["job"], ran), nil
			})
			if err != nil {
				t.Fatal(err)
			}
			journal := newKeyedJournal()
			for _, pass := range []string{"first", "resumed"} {
				ctx := newContext(context.Background(), newActivationTestContext(&recordingActivationWriter{}).invocation, journal, "project-1")
				var got []any
				for _, jobs := range test.agents {
					agent, err := NewAgent("watcher", WithAgentModel(geminiWithoutIDs(jobs...)), WithAgentTools(tool))
					if err != nil {
						t.Fatal(err)
					}
					result, err := agent.Run(ctx, AgentInput{Message: "go"})
					if err != nil {
						t.Fatalf("%s run: %v", pass, err)
					}
					for _, call := range result.ToolCallDetails {
						if call.Error != "" {
							t.Fatalf("%s run: tool error %s", pass, call.Error)
						}
						got = append(got, call.Result)
					}
				}
				if !reflect.DeepEqual(got, test.want) {
					t.Fatalf("%s run gave the model %v, want %v", pass, got, test.want)
				}
			}
			if ran != 2 {
				t.Fatalf("the tool ran %d times across both runs, want 2", ran)
			}
		})
	}
}

func TestGeminiFallbackToolCallIDsDifferWithinAndBetweenResponses(t *testing.T) {
	candidates := []any{map[string]any{"content": map[string]any{"parts": []any{
		map[string]any{"functionCall": map[string]any{"name": "a"}},
		map[string]any{"functionCall": map[string]any{"name": "a"}},
		map[string]any{"functionCall": map[string]any{"name": "a", "id": "from-gemini"}},
	}}}}
	seen := map[string]bool{}
	for range 2 {
		_, _, calls := parseGoogleContent(candidates)
		if len(calls) != 3 || calls[2].ID != "from-gemini" {
			t.Fatalf("calls = %#v", calls)
		}
		for _, call := range calls[:2] {
			if call.ID == "" || seen[call.ID] {
				t.Fatalf("ID %q is empty or repeated", call.ID)
			}
			seen[call.ID] = true
		}
	}
}
