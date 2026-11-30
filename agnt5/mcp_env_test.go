package agnt5

import (
	"context"
	"os"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestStdioMCPServerGetsOnlyAllowlistedAndDeclaredEnv(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the allowlist differs on Windows; see TestMCPChildEnvWindowsRules")
	}
	// Variables only the worker has, standing in for AGNT5 and provider keys.
	t.Setenv("AGNT5_MCP_TEST_WORKER_SECRET", "worker-secret")
	t.Setenv("OPENAI_API_KEY", "sk-worker")
	t.Setenv("HOME", "/inherited-home")
	t.Setenv("TERM", "xterm-test")
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	transport, err := NewStdioMCPTransportConfig(context.Background(), ServerConfig{
		Transport: TransportTypeStdio,
		Command:   executable,
		Args:      []string{"-test.run=^TestMCPStdioHelperProcess$"},
		Env: map[string]string{
			"AGNT5_MCP_HELPER": "1",
			"DECLARED":         "from-config",
			"TERM":             "declared-term",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = transport.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	result, err := transport.Request(ctx, "env", nil)
	if err != nil {
		t.Fatal(err)
	}
	child := map[string]string{}
	for _, entry := range result["env"].([]any) {
		name, value, _ := strings.Cut(entry.(string), "=")
		child[name] = value
	}

	allowed := []string{"HOME", "LOGNAME", "PATH", "SHELL", "TERM", "USER", "AGNT5_MCP_HELPER", "DECLARED",
		// The helper is this test binary, whose TestMain sets this in its own process.
		"OTEL_EXPORTER_OTLP_ENDPOINT"}
	for name := range child {
		if !slices.Contains(allowed, name) {
			t.Errorf("MCP server inherited %s", name)
		}
	}
	want := map[string]string{
		"AGNT5_MCP_HELPER": "1",
		"DECLARED":         "from-config",
		"TERM":             "declared-term",
		"HOME":             "/inherited-home",
		"PATH":             os.Getenv("PATH"),
	}
	for name, value := range want {
		if child[name] != value {
			t.Errorf("child %s = %q, want %q", name, child[name], value)
		}
	}
}

func TestMCPChildEnvWindowsRules(t *testing.T) {
	parent := []string{
		"Path=C:\\Windows",
		"SystemRoot=C:\\Windows",
		"OPENAI_API_KEY=sk-worker",
		"=C:=C:\\",
		"USERPROFILE=C:\\Users\\me",
	}
	declared := map[string]string{"PATH": "C:\\tools", "DECLARED": "x"}
	got := mergeMCPChildEnv(declared, parent, mcpInheritedEnvWindows, true)
	want := []string{"DECLARED=x", "PATH=C:\\tools", "SystemRoot=C:\\Windows", "USERPROFILE=C:\\Users\\me"}
	if !slices.Equal(got, want) {
		t.Fatalf("child env = %q, want %q", got, want)
	}
}

func TestMCPChildEnvUnixRules(t *testing.T) {
	parent := []string{"PATH=/usr/bin", "Path=/odd", "HOME=/home/me", "GITHUB_TOKEN=ghp", "LANG=C", "MALFORMED"}
	declared := map[string]string{"HOME": "/declared"}
	got := mergeMCPChildEnv(declared, parent, mcpInheritedEnvUnix, false)
	want := []string{"HOME=/declared", "PATH=/usr/bin"}
	if !slices.Equal(got, want) {
		t.Fatalf("child env = %q, want %q", got, want)
	}
}
