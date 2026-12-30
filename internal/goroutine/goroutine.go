// Package goroutine tells apart the calls that goroutines make with one context.
package goroutine

import (
	"bytes"
	"runtime"
)

// ID names the goroutine it is called from. A step's function and a workflow
// can use the same context at the same time, and then nothing passed to a call
// says which of them made it.
func ID() string {
	var buf [64]byte
	// "goroutine 18 [running]: ..."
	fields := bytes.Fields(buf[:runtime.Stack(buf[:], false)])
	if len(fields) < 2 {
		return ""
	}
	return string(fields[1])
}
