package agnt5

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func captureMCPWarnings(t *testing.T) *lockedBuffer {
	t.Helper()
	warnings := &lockedBuffer{}
	previous := mcpWarnOutput
	mcpWarnOutput = warnings
	t.Cleanup(func() { mcpWarnOutput = previous })
	return warnings
}

func startHelperMCPServer(t *testing.T, env map[string]string) *StdioMCPTransport {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	env["AGNT5_MCP_HELPER"] = "1"
	transport, err := NewStdioMCPTransportConfig(context.Background(), ServerConfig{
		Transport: TransportTypeStdio,
		Command:   executable,
		Args:      []string{"-test.run=^TestMCPStdioHelperProcess$"},
		Env:       env,
	})
	if err != nil {
		t.Fatal(err)
	}
	return transport
}

func waitForMCPProcess(t *testing.T, transport *StdioMCPTransport) {
	t.Helper()
	select {
	case <-transport.processDone:
	case <-time.After(10 * time.Second):
		t.Fatal("MCP server did not exit")
	}
}

func TestStdioMCPServerExitBeforeAnsweringLogsStderrTail(t *testing.T) {
	warnings := captureMCPWarnings(t)
	transport := startHelperMCPServer(t, map[string]string{"AGNT5_MCP_HELPER_STDERR_EXIT": "1"})
	defer func() { _ = transport.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := transport.Request(ctx, "initialize", nil); !errors.Is(err, ErrMCPTransportClosed) {
		t.Fatalf("request err = %v, want ErrMCPTransportClosed", err)
	}
	waitForMCPProcess(t, transport)

	got := warnings.String()
	if !strings.HasPrefix(got, "[WARN] agnt5 ") || !strings.Contains(got, "exited before answering") {
		t.Fatalf("warning = %q", got)
	}
	// The last 20 of 30 lines, and nothing older.
	for i := 11; i <= 30; i++ {
		if line := fmt.Sprintf("helper stderr line %02d", i); !strings.Contains(got, line) {
			t.Errorf("warning is missing %q", line)
		}
	}
	if strings.Contains(got, "helper stderr line 10") {
		t.Errorf("warning kept more than the last 20 lines: %q", got)
	}
}

func TestStdioMCPServerClosedAfterAnsweringDoesNotWarn(t *testing.T) {
	warnings := captureMCPWarnings(t)
	transport := startHelperMCPServer(t, map[string]string{})
	client, err := NewMCPClient(transport)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListTools(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	waitForMCPProcess(t, transport)
	if got := warnings.String(); got != "" {
		t.Fatalf("warned after a normal close: %q", got)
	}
}

func TestMCPStderrTailKeepsTheLastLines(t *testing.T) {
	tail := newMCPStderrTail(3)
	_, _ = tail.Write([]byte("one\ntwo\nthr"))
	_, _ = tail.Write([]byte("ee\nfour\nfive"))
	if got, want := tail.lines(), []string{"three", "four", "five"}; strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("lines = %q, want %q", got, want)
	}
	// A line with no newline cannot grow without bound.
	long := newMCPStderrTail(2)
	_, _ = long.Write(bytes.Repeat([]byte("x"), 10*mcpStderrMaxLineBytes))
	if got := long.lines(); len(got) != 1 || len(got[0]) > mcpStderrMaxLineBytes {
		t.Fatalf("unterminated line kept %d bytes", len(strings.Join(got, "")))
	}
}
