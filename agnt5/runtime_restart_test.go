package agnt5

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

// These tests kill a worker process while a real agnt5-runtime holds its run.
// Point AGNT5_RUNTIME_BIN at the binary, which ships in the
// ghcr.io/agnt5dev/agnt5-runtime image at /usr/local/bin/agnt5-runtime.
// Without it they are skipped.

const (
	restartEffectsFileEnv = "AGNT5_TEST_RESTART_EFFECTS"
	restartPause          = 6 * time.Second
)

// TestRestartWorkerProcess is the worker the restart test starts and kills,
// not a test: it returns at once unless the restart test ran it.
func TestRestartWorkerProcess(t *testing.T) {
	effects := os.Getenv(restartEffectsFileEnv)
	if effects == "" {
		t.Skip("run by TestAPauseSurvivesAWorkerRestart")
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
	worker := NewWorker("sdk-restart-tests")
	if err := RegisterWorkflow(worker, "pause_between_steps", func(ctx *Context, _ map[string]any) (string, error) {
		if _, err := Step(ctx, "before", record("before")); err != nil {
			return "", err
		}
		if err := ctx.Sleep(restartPause); err != nil {
			return "", err
		}
		return Step(ctx, "after", record("after"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestAPauseSurvivesAWorkerRestart(t *testing.T) {
	binary := os.Getenv("AGNT5_RUNTIME_BIN")
	if binary == "" {
		t.Skip("set AGNT5_RUNTIME_BIN to an agnt5-runtime binary to run this test")
	}
	dir := t.TempDir()
	effects := filepath.Join(dir, "effects")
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
	startWorker := func(name string) *exec.Cmd {
		return startProcess(t, filepath.Join(dir, name+".log"),
			exec.Command(os.Args[0], "-test.run=^TestRestartWorkerProcess$"), map[string]string{
				restartEffectsFileEnv:  effects,
				envWorkerMode:          string(WorkerModePull),
				envCoordinatorEndpoint: "http://" + grpcAddress,
				envEngineURL:           "http://" + grpcAddress,
				envProjectID:           "sdk-tests",
				envDeploymentID:        "local",
			})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	client, err := NewClient("http://" + httpAddress)
	if err != nil {
		t.Fatal(err)
	}
	eventCount := func(runID, eventType string) int {
		events, err := client.GetEvents(ctx, runID)
		if err != nil {
			return 0
		}
		count := 0
		for _, event := range events.Items {
			if event.EventType == eventType {
				count++
			}
		}
		return count
	}

	first := startWorker("first-worker")
	started := time.Now()
	run, err := client.Submit(ctx, "pause_between_steps", nil, WithSubmitComponentType(ComponentTypeWorkflow))
	if err != nil {
		t.Fatal(err)
	}
	// A pause kept inside the worker never gets here.
	waitUntil(t, "the runtime to hold the pause", 30*time.Second, func() bool {
		return eventCount(run.RunID, "timer.scheduled") > 0
	})
	if err := first.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	startWorker("second-worker")

	// WaitForResult would return while the run is paused.
	var result *RunResponse
	waitUntil(t, "the run to end", 2*time.Minute, func() bool {
		result, err = client.GetResult(ctx, run.RunID)
		return err == nil && (result.Status == RunStatusCompleted || result.Status == RunStatusFailed)
	})
	if string(result.Output) != `"after"` {
		t.Fatalf("result = %+v", result)
	}
	content, err := os.ReadFile(effects)
	if err != nil {
		t.Fatal(err)
	}
	if ran := strings.Fields(string(content)); !slices.Equal(ran, []string{"before", "after"}) {
		t.Fatalf("steps ran as %v, want each once", ran)
	}
	if timers := eventCount(run.RunID, "timer.scheduled"); timers != 1 {
		t.Fatalf("the pause was scheduled %d times, want once", timers)
	}
	if elapsed := time.Since(started); elapsed < restartPause {
		t.Fatalf("the run took %s, less than its pause", elapsed)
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
