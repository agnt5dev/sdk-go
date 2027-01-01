package agnt5

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// These tests run a worker process against a real agnt5-runtime, and kill the
// worker in some of them. Point AGNT5_RUNTIME_BIN at the binary, which ships in
// the ghcr.io/agnt5dev/agnt5-runtime image at /usr/local/bin/agnt5-runtime.
// Without it they are skipped, unless AGNT5_REQUIRE_RUNTIME=1, as in CI.

const (
	restartEffectsFileEnv = "AGNT5_TEST_RESTART_EFFECTS"
	restartPause          = 6 * time.Second
)

// TestRestartWorkerProcess is the worker the restart test starts and kills,
// not a test: it returns at once unless the restart test ran it.
func TestRestartWorkerProcess(t *testing.T) {
	effects := os.Getenv(restartEffectsFileEnv)
	if effects == "" {
		t.Skip("run by the tests below")
	}
	record := func(effect string) func(*Context) (string, error) {
		return func(*Context) (string, error) {
			file, err := os.OpenFile(effects, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
			if err != nil {
				return "", err
			}
			defer file.Close()
			_, err = fmt.Fprintln(file, effect)
			return effect, err
		}
	}
	// The body of a step that pauses between two steps of its own.
	pausing := func(ctx *Context, name string) (string, error) {
		if _, err := Step(ctx, "before", record(name+"-before")); err != nil {
			return "", err
		}
		if err := ctx.Sleep(3 * time.Second); err != nil {
			return "", err
		}
		return Step(ctx, "after", record(name+"-after"))
	}
	declared, err := NewStep("outer", pausing)
	if err != nil {
		t.Fatal(err)
	}
	inline := func(ctx *Context, name string) error {
		_, err := Step(ctx, "outer", func(ctx *Context) (string, error) { return pausing(ctx, name) })
		return err
	}
	// The body of a step that is tried three times: a step inside it fails once,
	// and it fails itself once after a pause. failOnce notes a failure in the
	// file, as another worker may come next.
	failOnce := func(name string) error {
		content, err := os.ReadFile(effects)
		if err != nil || slices.Contains(strings.Fields(string(content)), name) {
			return err
		}
		if _, err := record(name)(nil); err != nil {
			return err
		}
		return errors.New(name)
	}
	exitOnce := false
	retrying := func(ctx *Context, _ string) (string, error) {
		if exitOnce && ctx.Attempt() > 0 && failOnce("worker-lost") != nil {
			os.Exit(0)
		}
		if _, err := Step(ctx, "reserve", record("reserve")); err != nil {
			return "", err
		}
		if _, err := Step(ctx, "charge", func(ctx *Context) (string, error) {
			if _, err := Step(ctx, "check", record("check")); err != nil {
				return "", err
			}
			if err := failOnce("charge-failed"); err != nil {
				return "", err
			}
			return record("charge")(ctx)
		}); err != nil {
			return "", err
		}
		if err := ctx.Sleep(3 * time.Second); err != nil {
			return "", err
		}
		return "after", failOnce("outer-failed")
	}
	// Three tries are just enough: the pause doesn't use one up. A lost worker
	// does, and so does the inner step's recorded failure that then comes back.
	retried, err := NewStep("retried", retrying, StepConfig{MaxAttempts: 3})
	if err != nil {
		t.Fatal(err)
	}
	retriedOnLostWorker, err := NewStep("retried", retrying, StepConfig{MaxAttempts: 5})
	if err != nil {
		t.Fatal(err)
	}
	// The workflow's own pauses come after a step that had one. A run that
	// numbers them with the step's skips the second, and has no timer for it.
	thenPauseTwice := func(step func(*Context, string) error) func(*Context, map[string]any) (string, error) {
		return func(ctx *Context, _ map[string]any) (string, error) {
			if err := step(ctx, "outer"); err != nil {
				return "", err
			}
			for _, name := range []string{"between", "after"} {
				if err := ctx.Sleep(time.Second); err != nil {
					return "", err
				}
				if _, err := Step(ctx, name, record(name)); err != nil {
					return "", err
				}
			}
			return "after", nil
		}
	}
	// The workflow asks, and then a step asks.
	askTwice := func(askInStep func(*Context) error) func(*Context, map[string]any) (string, error) {
		return func(ctx *Context, _ map[string]any) (string, error) {
			if _, err := ctx.AskUser(UserInputRequest{Prompt: "the workflow's"}); err != nil {
				return "", err
			}
			return "after", askInStep(ctx)
		}
	}
	askInStep := func(ctx *Context, _ string) (string, error) {
		return ctx.AskUser(UserInputRequest{Prompt: "the step's"})
	}
	declaredAsk, err := NewStep("ask", askInStep)
	if err != nil {
		t.Fatal(err)
	}
	worker := NewWorker("sdk-restart-tests")
	if err := RegisterFunction(worker, "retried", retrying, WithRetry(3, 0, 0)); err != nil {
		t.Fatal(err)
	}
	for name, workflow := range map[string]func(*Context, map[string]any) (string, error){
		"pause_between_steps": func(ctx *Context, _ map[string]any) (string, error) {
			if _, err := Step(ctx, "before", record("before")); err != nil {
				return "", err
			}
			if err := ctx.Sleep(restartPause); err != nil {
				return "", err
			}
			return Step(ctx, "after", record("after"))
		},
		"pause_in_step": thenPauseTwice(inline),
		"pause_in_declared_step": thenPauseTwice(func(ctx *Context, name string) error {
			_, err := declared.Execute(ctx, name, name)
			return err
		}),
		"pause_in_repeated_steps": func(ctx *Context, _ map[string]any) (string, error) {
			for _, name := range []string{"first", "second"} {
				if err := inline(ctx, name); err != nil {
					return "", err
				}
			}
			return Step(ctx, "after", record("after"))
		},
		"retry_step": func(ctx *Context, _ map[string]any) (string, error) {
			return Step(ctx, "retried", func(ctx *Context) (string, error) { return retrying(ctx, "") })
		},
		"retry_declared_step_on_a_lost_worker": func(ctx *Context, _ map[string]any) (string, error) {
			exitOnce = true
			return retriedOnLostWorker.Execute(ctx, "", "once")
		},
		"retry_declared_step": func(ctx *Context, _ map[string]any) (string, error) {
			return retried.Execute(ctx, "", "once")
		},
		"ask_then_ask_in_step": askTwice(func(ctx *Context) error {
			_, err := Step(ctx, "ask", func(ctx *Context) (string, error) { return askInStep(ctx, "") })
			return err
		}),
		"ask_then_ask_in_declared_step": askTwice(func(ctx *Context) error {
			_, err := declaredAsk.Execute(ctx, "", "ask")
			return err
		}),
	} {
		if err := RegisterWorkflow(worker, name, workflow); err != nil {
			t.Fatal(err)
		}
	}
	if err := worker.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestAPauseSurvivesAWorkerRestart(t *testing.T) {
	t.Parallel()
	started := time.Now()
	runOnRealRuntime(t, realRuntimeRun{workflow: "pause_between_steps", killWorker: true, ran: []string{"before", "after"}, pauses: 1})
	if elapsed := time.Since(started); elapsed < restartPause {
		t.Fatalf("the run took %s, less than its pause", elapsed)
	}
}

func TestPausesInsideStepsOnARealRuntime(t *testing.T) {
	t.Parallel()
	once := []string{"outer-before", "outer-after", "between", "after"}
	repeated := []string{"first-before", "first-after", "second-before", "second-after", "after"}
	retried := []string{"reserve", "check", "charge-failed", "charge", "outer-failed"}
	for name, run := range map[string]realRuntimeRun{
		"retried Step": {workflow: "retry_step", ran: retried, pauses: 1},
		"retried Step, worker killed in the pause": {workflow: "retry_step", killWorker: true, ran: retried, pauses: 1},
		"retried NewStep":                          {workflow: "retry_declared_step", ran: retried, pauses: 1},
		"retried NewStep, worker lost between tries": {
			workflow: "retry_declared_step_on_a_lost_worker", losesWorker: true,
			ran: []string{"reserve", "check", "charge-failed", "worker-lost", "charge", "outer-failed"}, pauses: 1,
		},
		"retried NewStep, worker killed in the pause": {workflow: "retry_declared_step", killWorker: true, ran: retried, pauses: 1},
		"Step":                                {workflow: "pause_in_step", ran: once, pauses: 3},
		"Step, with a hash":                   {workflow: "pause_in_step", hash: true, ran: once, pauses: 3},
		"Step, worker killed in the pause":    {workflow: "pause_in_step", killWorker: true, ran: once, pauses: 3},
		"NewStep":                             {workflow: "pause_in_declared_step", ran: once, pauses: 3},
		"NewStep, with a hash":                {workflow: "pause_in_declared_step", hash: true, ran: once, pauses: 3},
		"NewStep, worker killed in the pause": {workflow: "pause_in_declared_step", killWorker: true, ran: once, pauses: 3},
		"repeated Step":                       {workflow: "pause_in_repeated_steps", ran: repeated, pauses: 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			runOnRealRuntime(t, run)
		})
	}
}

// The run is left waiting for its second answer: runtime 0.1.0 drops it, and
// can't go on after a question inside a step.
func TestAQuestionInsideAStepHasItsOwnNumberOnARealRuntime(t *testing.T) {
	t.Parallel()
	for _, workflow := range []string{"ask_then_ask_in_step", "ask_then_ask_in_declared_step"} {
		for name, hash := range map[string]bool{"": false, ", with a hash": true} {
			t.Run(workflow+name, func(t *testing.T) {
				t.Parallel()
				runtime := startRealRuntime(t, hash)
				runtime.startWorker("worker")
				run, err := runtime.client.Submit(t.Context(), workflow, nil, WithSubmitComponentType(ComponentTypeWorkflow))
				if err != nil {
					t.Fatal(err)
				}
				waitForPauses := func(count int) []RunEvent {
					var pauses []RunEvent
					waitUntil(t, fmt.Sprintf("question %d", count), 2*time.Minute, func() bool {
						pauses = runtime.events(run.RunID, "workflow.paused")
						return len(pauses) >= count
					})
					return pauses
				}
				waitForPauses(1)
				if _, err := runtime.client.ResumeWorkflow(t.Context(), run.RunID, "yes"); err != nil {
					t.Fatal(err)
				}
				pauses := waitForPauses(2)
				for number, prompt := range []string{"the workflow's", "the step's"} {
					pause := pauses[number].Metadata
					if pause["pause_index"] != strconv.Itoa(number) || pause["question"] != prompt {
						t.Fatalf("question %d paused the run with %v", number, pause)
					}
				}
				// The answer, and which questions the two numbers are of.
				var held map[string]string
				saved, _ := pauses[1].Metadata["step_events"].(string)
				if err := json.Unmarshal([]byte(saved), &held); err != nil {
					t.Fatalf("step_events = %q: %v", saved, err)
				}
				if held["0"] != "yes" || held["q:0"] != "0" || !strings.HasSuffix(held["q:1"], ":0") {
					t.Fatalf("the second pause holds %v", held)
				}
			})
		}
	}
}

// realRuntimeRun is one run of a workflow of TestRestartWorkerProcess, and what
// it must have done by its end.
type realRuntimeRun struct {
	workflow string
	// hash gives the worker the artifact fingerprint a deployed one has.
	hash bool
	// killWorker kills the worker in the run's first pause and starts another.
	killWorker bool
	// losesWorker says that the worker ends on its own, before the first pause.
	losesWorker bool
	ran         []string
	pauses      int
}

type realRuntime struct {
	client      *Client
	startWorker func(name string) *exec.Cmd
	dir         string
}

func startRealRuntime(t *testing.T, hash bool) realRuntime {
	t.Helper()
	binary := os.Getenv("AGNT5_RUNTIME_BIN")
	if binary == "" {
		const message = "set AGNT5_RUNTIME_BIN to an agnt5-runtime binary to run this test"
		if os.Getenv("AGNT5_REQUIRE_RUNTIME") == "1" {
			t.Fatal(message)
		}
		t.Skip(message)
	}
	dir := t.TempDir()
	httpAddress, grpcAddress := freeAddress(t), freeAddress(t)
	startProcess(t, filepath.Join(dir, "runtime.log"), exec.Command(binary), map[string]string{
		"AGNT5_DATABASE_BACKEND":  "sqlite",
		"AGNT5_SQLITE_PATH":       filepath.Join(dir, "runtime.db"),
		"AGNT5_HTTP_ADDR":         httpAddress,
		"AGNT5_GRPC_ADDR":         grpcAddress,
		"AGNT5_RUNTIME_NAMESPACE": "sdk-restart-" + filepath.Base(dir),
		envProjectID:              "sdk-tests",
		envDeploymentID:           "local",
	})
	waitUntil(t, "the runtime to be ready", 30*time.Second, func() bool {
		response, err := http.Get("http://" + httpAddress + "/readyz")
		if err != nil {
			return false
		}
		response.Body.Close()
		return response.StatusCode == http.StatusOK
	})
	workerEnv := map[string]string{
		restartEffectsFileEnv:  filepath.Join(dir, "effects"),
		envWorkerMode:          string(WorkerModePull),
		envCoordinatorEndpoint: "http://" + grpcAddress,
		envEngineURL:           "http://" + grpcAddress,
		envProjectID:           "sdk-tests",
		envDeploymentID:        "local",
	}
	if hash {
		workerEnv[envActivationArtifactSHA256] = strings.Repeat("ab", 32)
	}
	startWorker := func(name string) *exec.Cmd {
		return startProcess(t, filepath.Join(dir, name+".log"),
			exec.Command(os.Args[0], "-test.run=^TestRestartWorkerProcess$"), workerEnv)
	}
	client, err := NewClient("http://" + httpAddress)
	if err != nil {
		t.Fatal(err)
	}
	return realRuntime{client: client, startWorker: startWorker, dir: dir}
}

func (r realRuntime) events(runID, eventType string) []RunEvent {
	response, err := r.client.GetEvents(context.Background(), runID)
	if err != nil {
		return nil
	}
	return slices.DeleteFunc(response.Items, func(event RunEvent) bool { return event.EventType != eventType })
}

func runOnRealRuntime(t *testing.T, want realRuntimeRun) {
	t.Helper()
	runtime := startRealRuntime(t, want.hash)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	first := runtime.startWorker("first-worker")
	run, err := runtime.client.Submit(ctx, want.workflow, nil, WithSubmitComponentType(ComponentTypeWorkflow))
	if err != nil {
		t.Fatal(err)
	}
	if want.losesWorker {
		if err := first.Wait(); err != nil {
			t.Fatal(err)
		}
		runtime.startWorker("second-worker")
	}
	// A pause kept inside the worker never gets here.
	waitUntil(t, "the runtime to hold the pause", 3*time.Minute, func() bool {
		return len(runtime.events(run.RunID, "timer.scheduled")) > 0
	})
	if want.killWorker {
		if err := first.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		runtime.startWorker("second-worker")
	}

	// WaitForResult would return while the run is paused.
	var result *RunResponse
	// Runtime 0.1.0 can take a minute to go on after each pause.
	waitUntil(t, "the run to end", 5*time.Minute, func() bool {
		result, err = runtime.client.GetResult(ctx, run.RunID)
		return err == nil && (result.Status == RunStatusCompleted || result.Status == RunStatusFailed)
	})
	if string(result.Output) != `"after"` {
		t.Fatalf("result = %+v", result)
	}
	content, err := os.ReadFile(filepath.Join(runtime.dir, "effects"))
	if err != nil {
		t.Fatal(err)
	}
	if ran := strings.Fields(string(content)); !slices.Equal(ran, want.ran) {
		t.Fatalf("steps ran as %v, want %v", ran, want.ran)
	}
	if timers := len(runtime.events(run.RunID, "timer.scheduled")); timers != want.pauses {
		t.Fatalf("the run scheduled %d pauses, want %d", timers, want.pauses)
	}
}

// startProcess runs a command with its own settings only: none of the AGNT5
// variables of the shell that runs the tests.
func startProcess(t *testing.T, logPath string, command *exec.Cmd, env map[string]string) *exec.Cmd {
	t.Helper()
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	command.Stdout, command.Stderr = log, log
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "AGNT5_") {
			command.Env = append(command.Env, entry)
		}
	}
	for name, value := range env {
		command.Env = append(command.Env, name+"="+value)
	}
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = command.Process.Signal(syscall.SIGTERM)
		done := make(chan struct{})
		go func() { _ = command.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			_ = command.Process.Kill()
			<-done
		}
		log.Close()
		if t.Failed() {
			content, _ := os.ReadFile(logPath)
			t.Logf("%s:\n%s", filepath.Base(logPath), content[max(0, len(content)-4000):])
		}
	})
	return command
}

func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().String()
}

func waitUntil(t *testing.T, what string, timeout time.Duration, holds func() bool) {
	t.Helper()
	for deadline := time.Now().Add(timeout); !holds(); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
	}
}
