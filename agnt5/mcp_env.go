package agnt5

import (
	"os"
	"runtime"
	"sort"
	"strings"
)

// Worker variables an MCP stdio server inherits: enough to find and run
// programs, and nothing that holds a credential. These are the lists the
// official MCP SDKs and sdk-core use, so a server config that works with them
// works here.
var (
	mcpInheritedEnvUnix    = []string{"HOME", "LOGNAME", "PATH", "SHELL", "TERM", "USER"}
	mcpInheritedEnvWindows = []string{
		"APPDATA",
		"HOMEDRIVE",
		"HOMEPATH",
		"LOCALAPPDATA",
		"PATH",
		"PROCESSOR_ARCHITECTURE",
		"PROGRAMFILES",
		"SYSTEMDRIVE",
		"SYSTEMROOT",
		"TEMP",
		"USERNAME",
		"USERPROFILE",
	}
)

// mcpStdioChildEnv is the environment for an MCP stdio server.
//
// MCP servers are often third-party programs, and the worker's environment
// holds AGNT5 and model provider keys, so the server gets only the
// allowlisted variables plus what its config declares. Declared values win.
func mcpStdioChildEnv(declared map[string]string) []string {
	if runtime.GOOS == "windows" {
		return mergeMCPChildEnv(declared, os.Environ(), mcpInheritedEnvWindows, true)
	}
	return mergeMCPChildEnv(declared, os.Environ(), mcpInheritedEnvUnix, false)
}

// mergeMCPChildEnv is mcpStdioChildEnv with the allowlist and name matching
// passed in, so the Windows rules can be tested on any platform. It returns
// NAME=value entries sorted by name.
func mergeMCPChildEnv(declared map[string]string, parent []string, allowlist []string, ignoreCase bool) []string {
	sameName := func(a, b string) bool {
		if ignoreCase {
			return strings.EqualFold(a, b)
		}
		return a == b
	}
	matches := func(name string, names []string) bool {
		for _, candidate := range names {
			if sameName(candidate, name) {
				return true
			}
		}
		return false
	}
	declaredNames := make([]string, 0, len(declared))
	for name := range declared {
		declaredNames = append(declaredNames, name)
	}
	env := make([]string, 0, len(allowlist)+len(declared))
	for _, entry := range parent {
		name, _, ok := strings.Cut(entry, "=")
		// Windows treats Path and PATH as one variable. Keeping both would
		// leave the child's value to chance, so a declared name replaces an
		// inherited one in any case.
		if !ok || name == "" || !matches(name, allowlist) || matches(name, declaredNames) {
			continue
		}
		env = append(env, entry)
	}
	for name, value := range declared {
		env = append(env, name+"="+value)
	}
	sort.Strings(env)
	return env
}
