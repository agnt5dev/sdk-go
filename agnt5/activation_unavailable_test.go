package agnt5

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

type deploymentArtifactVector struct {
	Domain string `json:"domain"`
	Cases  []struct {
		Name           string  `json:"name"`
		DeploymentID   string  `json:"deployment_id"`
		ArtifactSHA256 *string `json:"artifact_sha256"`
		IsUUID         bool    `json:"is_uuid"`
	} `json:"cases"`
}

func TestArtifactIdentityIsDerivedAsEverySDKDerivesIt(t *testing.T) {
	raw, err := os.ReadFile("testdata/activation/deployment-artifact-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var vector deploymentArtifactVector
	if err := json.Unmarshal(raw, &vector); err != nil {
		t.Fatal(err)
	}
	if vector.Domain != deploymentArtifactIdentityDomain || len(vector.Cases) == 0 {
		t.Fatalf("vector domain = %q with %d cases", vector.Domain, len(vector.Cases))
	}
	for _, tc := range vector.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			digest, ok := derivedArtifactSHA256(tc.DeploymentID)
			if tc.ArtifactSHA256 == nil {
				if ok {
					t.Fatalf("derived %x, want none", digest)
				}
				return
			}
			if !ok || hex.EncodeToString(digest) != *tc.ArtifactSHA256 {
				t.Fatalf("derived %x (%t), want %s", digest, ok, *tc.ArtifactSHA256)
			}
			if _, isUUID := deploymentArtifactSHA256(tc.DeploymentID); isUUID != tc.IsUUID {
				t.Fatalf("recognized as a UUID = %t, want %t", isUUID, tc.IsUUID)
			}
		})
	}
}

// durableRuntime is what a runtime with durable steps and pauses offers.
var durableRuntime = []string{durableActivationV1Capability, durableSuspensionV1Capability}

func TestWorkerWithoutAConfiguredArtifactUsesDurableSteps(t *testing.T) {
	for _, deploymentID := range []string{"local", "01234567-89ab-cdef-0123-456789abcdef"} {
		t.Run(deploymentID, func(t *testing.T) {
			writer := &recordingActivationWriter{}
			worker := NewWorker("svc", WithProjectID("project-1"), WithDeploymentID(deploymentID))
			worker.checkpointWriter = writer
			if err := worker.applyProtocolNegotiation(durableRuntime, nil); err != nil {
				t.Fatalf("negotiate: %v", err)
			}
			if status := worker.DurableActivationStatus(); !status.Enabled || status.Degraded {
				t.Fatalf("status = %#v", status)
			}
			if err := RegisterWorkflow(worker, "workflow", func(ctx *Context, _ map[string]any) (string, error) {
				if _, err := Step(ctx, "load", func(*Context) (string, error) { return "loaded", nil }); err != nil {
					return "", err
				}
				return "done", ctx.Sleep(time.Hour)
			}); err != nil {
				t.Fatal(err)
			}

			_, err := worker.invoke(shortly(t), workflowInvocation())

			var suspended *durableSleepSuspensionError
			if !errors.As(err, &suspended) {
				t.Fatalf("a pause must be handed to the runtime, got %v", err)
			}
			want, _ := derivedArtifactSHA256(deploymentID)
			definition := activationDefinitionDigest(want, "workflow", defaultServiceVersion, mustCanonicalConfig(t, worker))
			if len(writer.beginRequests) != 2 {
				t.Fatalf("begin requests = %d, want the step's and the pause's", len(writer.beginRequests))
			}
			for _, begin := range writer.beginRequests {
				if hex.EncodeToString(begin.GetDefinitionDigest()) != hex.EncodeToString(definition) {
					t.Fatalf("%s: definition digest = %x, want %x", begin.GetStableKey(), begin.GetDefinitionDigest(), definition)
				}
			}
		})
	}
}

func TestDerivedArtifactAcceptsARunPinnedToTheSameDeployment(t *testing.T) {
	const deploymentID = "01234567-89ab-cdef-0123-456789abcdef"
	worker := NewWorker("svc", WithDeploymentID(deploymentID))
	if err := worker.applyProtocolNegotiation(durableRuntime, nil); err != nil {
		t.Fatal(err)
	}
	pinned, _ := deploymentArtifactSHA256(deploymentID)
	if err := worker.validateActivationArtifactPin(map[string]string{
		activationArtifactSHA256Metadata: hex.EncodeToString(pinned),
	}); err != nil {
		t.Fatalf("run pinned to this deployment was refused: %v", err)
	}
	if err := worker.validateActivationArtifactPin(map[string]string{
		activationArtifactSHA256Metadata: strings.Repeat("00", 32),
	}); !errors.Is(err, ErrNondeterministicReplay) {
		t.Fatalf("run pinned to another deployment: %v", err)
	}
}

func TestWorkerThatCannotUseDurableStepsRefusesThem(t *testing.T) {
	const deploymentID = "01234567-89ab-cdef-0123-456789abcdef"
	tests := []struct {
		name    string
		options []WorkerOption
		want    []string
	}{
		{
			name:    "durable mode off",
			options: []WorkerOption{WithDeploymentID(deploymentID), WithDurableActivationMode(DurableActivationDisabled)},
			want:    []string{"turned off", envDurableActivationMode},
		},
		{
			name:    "artifact of another deployment",
			options: []WorkerOption{WithDeploymentID(deploymentID), WithDurableActivationArtifact(strings.Repeat("00", 32))},
			want:    []string{"does not match", envActivationArtifactSHA256},
		},
		{
			name:    "unreadable artifact",
			options: []WorkerOption{WithDeploymentID(deploymentID), WithDurableActivationArtifact("not-a-hash")},
			want:    []string{"not a SHA-256", envActivationArtifactSHA256},
		},
		{
			name:    "no artifact and no deployment",
			options: nil,
			want:    []string{envDeploymentID, envActivationArtifactSHA256},
		},
	}
	calls := map[string]func(*Context, func()) error{
		"Step": func(ctx *Context, ran func()) error {
			_, err := Step(ctx, "charge", func(*Context) (string, error) { ran(); return "", nil })
			return err
		},
		"StepWithKey": func(ctx *Context, ran func()) error {
			_, err := StepWithKey(ctx, "charge", "order-1", func(*Context) (string, error) { ran(); return "", nil })
			return err
		},
		"Sleep": func(ctx *Context, _ func()) error { return ctx.Sleep(time.Hour) },
		"Now":   func(ctx *Context, _ func()) error { _, err := ctx.Now(); return err },
	}
	for _, tc := range tests {
		for callName, call := range calls {
			t.Run(tc.name+"/"+callName, func(t *testing.T) {
				t.Setenv(envDeploymentID, "")
				t.Setenv(envActivationArtifactSHA256, "")
				worker := NewWorker("svc", append([]WorkerOption{WithProjectID("project-1")}, tc.options...)...)
				worker.checkpointWriter = &recordingActivationWriter{}
				if err := worker.applyProtocolNegotiation(durableRuntime, nil); err != nil {
					t.Fatalf("a worker with no durable steps still serves functions: %v", err)
				}
				ran := false
				if err := RegisterWorkflow(worker, "workflow", func(ctx *Context, _ map[string]any) (string, error) {
					return "", call(ctx, func() { ran = true })
				}); err != nil {
					t.Fatal(err)
				}
				_, err := worker.invoke(shortly(t), workflowInvocation())

				if !errors.Is(err, ErrDurabilityUnavailable) {
					t.Fatalf("error = %v, want ErrDurabilityUnavailable", err)
				}
				for _, want := range tc.want {
					if !strings.Contains(err.Error(), want) {
						t.Fatalf("error %q does not say %q", err, want)
					}
				}
				if ran {
					t.Fatal("the work ran without durable steps")
				}
			})
		}
	}
}

func TestRefusingDurableStepsLeavesPlainFunctionsAlone(t *testing.T) {
	worker := NewWorker("svc", WithProjectID("project-1"), WithDeploymentID("local"),
		WithDurableActivationMode(DurableActivationDisabled))
	worker.checkpointWriter = &recordingActivationWriter{}
	if err := worker.applyProtocolNegotiation(durableRuntime, nil); err != nil {
		t.Fatal(err)
	}
	if err := RegisterFunction(worker, "echo", func(*Context, map[string]any) (string, error) { return "ok", nil }); err != nil {
		t.Fatal(err)
	}
	result, err := worker.invoke(shortly(t), Invocation{
		ID: "run-1", RunID: "run-1", ComponentName: "echo", ComponentType: ComponentTypeFunction, Input: []byte(`{}`),
	})
	if err != nil || string(result.Output) != `"ok"` {
		t.Fatalf("output = %s, error = %v", result.Output, err)
	}
}

// A runtime that offers no durable steps keeps the checkpoints it has always
// had, whatever this worker's own settings are.
func TestOlderRuntimeKeepsItsCheckpoints(t *testing.T) {
	for _, mode := range []DurableActivationMode{DurableActivationPreferred, DurableActivationDisabled} {
		t.Run(string(mode), func(t *testing.T) {
			worker := NewWorker("svc", WithDeploymentID("local"), WithDurableActivationMode(mode))
			if err := worker.applyProtocolNegotiation(nil, nil); err != nil {
				t.Fatal(err)
			}
			if err := RegisterWorkflow(worker, "workflow", func(ctx *Context, _ map[string]any) (string, error) {
				if err := ctx.Sleep(time.Millisecond); err != nil {
					return "", err
				}
				return Step(ctx, "load", func(*Context) (string, error) { return "loaded", nil })
			}); err != nil {
				t.Fatal(err)
			}
			result, err := worker.invoke(shortly(t), workflowInvocation())
			if err != nil || string(result.Output) != `"loaded"` {
				t.Fatalf("output = %s, error = %v", result.Output, err)
			}
		})
	}
}

// The runtime a worker reconnects to decides, not the one before it.
func TestRefusalFollowsTheSession(t *testing.T) {
	worker := NewWorker("svc", WithDeploymentID("local"), WithDurableActivationMode(DurableActivationDisabled))
	for _, session := range []struct {
		offered []string
		refuses bool
	}{{durableRuntime, true}, {nil, false}, {durableRuntime, true}} {
		if err := worker.applyProtocolNegotiation(session.offered, nil); err != nil {
			t.Fatal(err)
		}
		if got := worker.durableStepsRefusal() != ""; got != session.refuses {
			t.Fatalf("offered %v: refuses = %t, want %t", session.offered, got, session.refuses)
		}
	}
}

// shortly bounds a run whose pause would otherwise wait inside the worker.
func shortly(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func workflowInvocation() Invocation {
	return Invocation{
		ID: "run-1", RunID: "run-1", ComponentName: "workflow", ComponentType: ComponentTypeWorkflow,
		LeaseID: "lease-1", Input: []byte(`{}`),
		Metadata: map[string]string{"worker_session_id": "session-1"},
	}
}

func mustCanonicalConfig(t *testing.T, worker *Worker) []byte {
	t.Helper()
	component, ok := worker.registry.Get("workflow")
	if !ok {
		t.Fatal("workflow component missing")
	}
	config, err := canonicalActivationValue(component.Config)
	if err != nil {
		t.Fatal(err)
	}
	return config
}

// checkpointedRun answers for a run whose first steps were saved as
// checkpoints, by a worker that couldn't use durable steps.
type checkpointedRun struct {
	recordingActivationWriter
	saved   []savedCheckpoint
	lookups []string
}

type savedCheckpoint struct{ key, output, eventType string }

// checkpoints are the steps the worker before finished, in that order.
func checkpoints(pairs ...string) []savedCheckpoint {
	var saved []savedCheckpoint
	for i := 0; i < len(pairs); i += 2 {
		saved = append(saved, savedCheckpoint{pairs[i], strconv.Quote(pairs[i+1]), "checkpoint.created"})
	}
	return saved
}

// recorded has the runtime hold an activation's result, so begin replays it.
func (w *checkpointedRun) recorded(stepKey, output string) {
	w.beginOverride = func(request *pb.BeginActivationRequest) *pb.BeginActivationResponse {
		if request.GetStableKey() != stepKey {
			return nil
		}
		return &pb.BeginActivationResponse{
			Outcome:      pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY,
			ActivationId: activationID(request.GetProjectId(), request.GetRunId(), request.GetParentActivationId(), request.GetKind(), stepKey),
			Attempt:      1,
			ReplayResult: inlineActivationPayload([]byte(strconv.Quote(output))),
		}
	}
}

func (w *checkpointedRun) FindByStepKey(_ context.Context, request *pb.FindByStepKeyRequest) (*pb.FindByStepKeyResponse, error) {
	w.lookups = append(w.lookups, request.GetStepKey())
	for i, saved := range w.saved {
		if saved.key != request.GetStepKey() {
			continue
		}
		record := &pb.Record{StepKey: saved.key, Data: []byte(saved.output), EventType: saved.eventType}
		if saved.eventType != "" {
			record.Offset = uint64(100 + i)
		}
		return &pb.FindByStepKeyResponse{Found: true, Record: record}, nil
	}
	return &pb.FindByStepKeyResponse{}, nil
}

func TestRunBegunWithoutDurableStepsKeepsItsResults(t *testing.T) {
	retried := func(inv *Invocation) { inv.Attempt = 1 }
	answered := func(inv *Invocation) { inv.Metadata["user_response"], inv.Metadata["pause_index"] = "yes", "0" }
	// The runtime drops the answer when a later sleep's timer fires, and the
	// attempt is still the first one.
	slept := func(inv *Invocation) {
		inv.Metadata["timer_key"], inv.Metadata["activation_id"] = "sleep:0", "timer-1"
	}
	for name, continued := range map[string]func(*Invocation){
		"after a crash": retried, "after an answer": answered, "after an answer and a sleep": slept,
	} {
		t.Run(name, func(t *testing.T) {
			writer := &checkpointedRun{saved: checkpoints(
				"now:clock:0", "1700000000000000000", "step:quote:0", "quoted before", "step:charge:0", "charged before")}
			worker := NewWorker("svc", WithProjectID("project-1"), WithDeploymentID("local"))
			worker.checkpointWriter = writer
			if err := worker.applyProtocolNegotiation(durableRuntime, nil); err != nil {
				t.Fatal(err)
			}
			var ran []string
			if err := RegisterWorkflow(worker, "workflow", func(ctx *Context, _ map[string]any) (string, error) {
				at, err := ctx.Now()
				if err != nil {
					return "", err
				}
				if at.Unix() != 1700000000 {
					return "", fmt.Errorf("the recorded time changed to %s", at)
				}
				if _, err := Step(ctx, "quote", func(*Context) (string, error) { ran = append(ran, "quote"); return "", nil }); err != nil {
					return "", err
				}
				charged, err := Step(ctx, "charge", func(*Context) (string, error) { ran = append(ran, "charge"); return "charged again", nil })
				if err != nil {
					return "", err
				}
				if _, err := Step(ctx, "email", func(*Context) (string, error) { ran = append(ran, "email"); return "", nil }); err != nil {
					return "", err
				}
				_, err = Step(ctx, "ship", func(*Context) (string, error) { ran = append(ran, "ship"); return "", nil })
				return charged, err
			}); err != nil {
				t.Fatal(err)
			}
			inv := workflowInvocation()
			continued(&inv)

			result, err := worker.invoke(shortly(t), inv)

			if err != nil || string(result.Output) != `"charged before"` {
				t.Fatalf("output = %s, error = %v", result.Output, err)
			}
			if !slices.Equal(ran, []string{"email", "ship"}) {
				t.Fatalf("ran %v, want only the steps with no result", ran)
			}
		})
	}
}

// The version before numbered steps of one name across the whole run, so
// "step:charge:0" can be a charge made inside a finished step. The step
// outside must not take that one's result, nor run a second time.
func TestSavedResultOfANestedStepIsNotTheRootSteps(t *testing.T) {
	for _, tc := range []struct {
		name    string
		saved   []savedCheckpoint
		ran     []string
		refused bool // or the root charge gets "root before"
	}{
		{"both finished", checkpoints("step:charge:0", "nested", "step:order:0", "nested", "step:charge:1", "root before"), nil, true},
		{"the root one wasn't reached", checkpoints("step:charge:0", "nested", "step:order:0", "nested"), nil, true},
		// Each keeps its own: the one inside its result, and the root one runs.
		{"the outer step wasn't finished", checkpoints("step:charge:0", "nested before"), []string{"root"}, false},
		{"the nested one had a key of its own", checkpoints("step:charge:inner", "nested", "step:order:0", "nested", "step:charge:0", "root before"), nil, false},
		{
			"an attempt since the upgrade finished the outer step",
			append(checkpoints("step:charge:0", "nested"), savedCheckpoint{"step:order:0", `{}`, "workflow.step.completed"}),
			nil, true,
		},
		{
			// The runtime kept the results but not when each was saved.
			"the order isn't known",
			[]savedCheckpoint{{"step:charge:0", `"nested"`, ""}, {"step:order:0", `"nested"`, ""}},
			nil, true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writer := &checkpointedRun{saved: tc.saved}
			if last := tc.saved[len(tc.saved)-1]; last.eventType == "workflow.step.completed" {
				writer.recorded(last.key, "nested")
			}
			worker := NewWorker("svc", WithProjectID("project-1"), WithDeploymentID("local"))
			worker.checkpointWriter = writer
			if err := worker.applyProtocolNegotiation(durableRuntime, nil); err != nil {
				t.Fatal(err)
			}
			var ran []string
			if err := RegisterWorkflow(worker, "workflow", func(ctx *Context, _ map[string]any) (string, error) {
				charge := func(ctx *Context, which string) (string, error) {
					return Step(ctx, "charge", func(*Context) (string, error) { ran = append(ran, which); return which, nil })
				}
				if _, err := Step(ctx, "order", func(ctx *Context) (string, error) { return charge(ctx, "nested") }); err != nil {
					return "", err
				}
				return charge(ctx, "root")
			}); err != nil {
				t.Fatal(err)
			}
			inv := workflowInvocation()
			inv.Attempt = 1

			result, err := worker.invoke(shortly(t), inv)

			if !slices.Equal(ran, tc.ran) {
				t.Fatalf("ran %v, want %v", ran, tc.ran)
			}
			if !tc.refused {
				want := `"root before"`
				if len(tc.ran) > 0 {
					want = `"root"`
				}
				if err != nil || string(result.Output) != want {
					t.Fatalf("output = %s, error = %v", result.Output, err)
				}
				return
			}
			if !errors.Is(err, ErrNondeterministicReplay) || !strings.Contains(err.Error(), `"charge"`) {
				t.Fatalf("output = %s, error = %v, want the ambiguous step refused", result.Output, err)
			}
		})
	}
}

// An attempt since the upgrade recorded the step for good, so its result is
// the step's own even when the runtime no longer knows the order.
func TestStepRecordedSinceTheUpgradeIsReplayed(t *testing.T) {
	writer := &checkpointedRun{saved: []savedCheckpoint{{"step:quote:0", `"quoted"`, ""}, {"step:charge:0", `"charged"`, ""}}}
	writer.recorded("step:charge:0", "charged")
	worker := NewWorker("svc", WithProjectID("project-1"), WithDeploymentID("local"))
	worker.checkpointWriter = writer
	if err := worker.applyProtocolNegotiation(durableRuntime, nil); err != nil {
		t.Fatal(err)
	}
	again := func(*Context) (string, error) { return "", errors.New("ran again") }
	if err := RegisterWorkflow(worker, "workflow", func(ctx *Context, _ map[string]any) (string, error) {
		if _, err := Step(ctx, "quote", again); err != nil {
			return "", err
		}
		return Step(ctx, "charge", again)
	}); err != nil {
		t.Fatal(err)
	}
	inv := workflowInvocation()
	inv.Attempt = 1
	result, err := worker.invoke(shortly(t), inv)
	if err != nil || string(result.Output) != `"charged"` {
		t.Fatalf("output = %s, error = %v", result.Output, err)
	}
}

func TestOnlyAContinuedRunLooksForCheckpoints(t *testing.T) {
	configured, _ := deploymentArtifactSHA256("01234567-89ab-cdef-0123-456789abcdef")
	for _, tc := range []struct {
		name    string
		attempt int
		options []WorkerOption
	}{
		{"first attempt", 0, nil},
		// Its earlier attempts recorded activations, which begin replays.
		{"configured artifact", 1, []WorkerOption{WithDurableActivationArtifact(hex.EncodeToString(configured))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writer := &checkpointedRun{}
			worker := NewWorker("svc", append([]WorkerOption{WithProjectID("project-1"),
				WithDeploymentID("01234567-89ab-cdef-0123-456789abcdef")}, tc.options...)...)
			worker.checkpointWriter = writer
			if err := worker.applyProtocolNegotiation(durableRuntime, nil); err != nil {
				t.Fatal(err)
			}
			if err := RegisterWorkflow(worker, "workflow", func(ctx *Context, _ map[string]any) (string, error) {
				return Step(ctx, "charge", func(*Context) (string, error) { return "charged", nil })
			}); err != nil {
				t.Fatal(err)
			}
			inv := workflowInvocation()
			inv.Attempt = tc.attempt
			if _, err := worker.invoke(shortly(t), inv); err != nil {
				t.Fatal(err)
			}
			if len(writer.lookups) != 0 {
				t.Fatalf("looked up %v, want no extra calls", writer.lookups)
			}
		})
	}
}
