package agnt5

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
)

// mcpWarnOutput receives warnings about MCP stdio servers. Tests replace it.
var mcpWarnOutput io.Writer = os.Stderr

const (
	// mcpStderrTailLines is how many of a server's last stderr lines are
	// shown when it dies early, the same as sdk-core.
	mcpStderrTailLines = 20
	// mcpStderrMaxLineBytes bounds one line, so a server that never writes
	// a newline cannot grow the buffer.
	mcpStderrMaxLineBytes = 4096
)

// mcpStderrTail keeps the last lines an MCP stdio server wrote to stderr.
//
// A server that exits before answering usually says why on stderr: a
// missing variable now that it no longer inherits the worker's environment,
// or a bad argument. Write only appends under a lock, so the child never
// waits on the worker to read its stderr.
type mcpStderrTail struct {
	mu      sync.Mutex
	max     int
	ring    []string
	partial []byte
}

func newMCPStderrTail(maxLines int) *mcpStderrTail {
	return &mcpStderrTail{max: maxLines}
}

func (t *mcpStderrTail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	rest := p
	for {
		newline := bytes.IndexByte(rest, '\n')
		if newline < 0 {
			break
		}
		t.appendPartial(rest[:newline])
		t.push(string(t.partial))
		t.partial = t.partial[:0]
		rest = rest[newline+1:]
	}
	t.appendPartial(rest)
	return len(p), nil
}

// appendPartial adds to the unfinished line, keeping only its last
// mcpStderrMaxLineBytes bytes.
func (t *mcpStderrTail) appendPartial(b []byte) {
	t.partial = append(t.partial, b...)
	if excess := len(t.partial) - mcpStderrMaxLineBytes; excess > 0 {
		t.partial = append(t.partial[:0], t.partial[excess:]...)
	}
}

func (t *mcpStderrTail) push(line string) {
	t.ring = append(t.ring, strings.TrimRight(line, "\r"))
	if len(t.ring) > t.max {
		t.ring = t.ring[len(t.ring)-t.max:]
	}
}

// lines returns the kept lines, oldest first, including an unfinished last line.
func (t *mcpStderrTail) lines() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	lines := append([]string(nil), t.ring...)
	if len(t.partial) > 0 {
		lines = append(lines, string(t.partial))
		if len(lines) > t.max {
			lines = lines[len(lines)-t.max:]
		}
	}
	return lines
}

func warnMCPServerExitedEarly(command string, tail *mcpStderrTail, exitErr error) {
	status := "exited"
	if exitErr != nil {
		status = exitErr.Error()
	}
	fmt.Fprintf(mcpWarnOutput, "[WARN] agnt5 MCP server %q exited before answering (%s). Last stderr lines:\n%s\n",
		command, status, strings.Join(tail.lines(), "\n"))
}
