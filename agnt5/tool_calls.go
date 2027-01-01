package agnt5

import (
	"errors"
	"reflect"
	"runtime"
	"time"
)

// toolCallRun is one tool call of a model reply, from its start to how it
// ended.
type toolCallRun struct {
	call          ToolCall
	tool          Tool
	found         bool
	record        AgentToolCall
	correlationID string
	startedAt     time.Time
	duration      time.Duration
	// recorded reports whether the runtime records the call, so the agent sends
	// no tool_call events for it.
	recorded bool

	output         any
	recordedOutput []byte
	err            error

	panicked any
	// exited is set when the tool ended its goroutine with runtime.Goexit.
	exited bool
}

// childReservation is the record key a child agent takes instead of counting
// for one itself. Children of one name are numbered, and those that run
// together can get there in any order.
type childReservation struct {
	agent     *Agent
	stableKey string
}

// sandboxSlot holds the sandbox of an agent that runs beside other tool calls,
// so that it doesn't replace theirs.
type sandboxSlot struct {
	sandbox SandboxRunner
}

// nestedAgentUse is what an agent used as a tool needs of the calls beside it.
type nestedAgentUse struct {
	// canOverlap is false when the agent, or one it can run, holds a tool that
	// must keep its place.
	canOverlap bool
	sandboxes  []SandboxRunner
}

func (a *Agent) nestedUse() nestedAgentUse {
	use := nestedAgentUse{canOverlap: true}
	seen := map[*Agent]bool{}
	var visit func(agent *Agent)
	visit = func(agent *Agent) {
		if agent == nil || seen[agent] {
			return
		}
		seen[agent] = true
		if agent.Sandbox != nil {
			use.sandboxes = append(use.sandboxes, agent.Sandbox)
		}
		for _, tool := range agent.Tools {
			if tool.sandbox != nil {
				use.sandboxes = append(use.sandboxes, tool.sandbox)
			}
			switch {
			case tool.agent != nil:
				visit(tool.agent)
			case tool.DisableDurableActivation:
				// It may ask a person, and answers are matched to pauses by
				// position.
				use.canOverlap = false
			case tool.runsInOrder && agent.Sandbox == nil:
				// It works in the workspace of the agent calling this one.
				use.canOverlap = false
			}
		}
		for _, handoff := range agent.Handoffs {
			visit(handoff.Agent)
		}
	}
	visit(a)
	return use
}

// shareSandbox reports whether two lists have a sandbox in common. One that
// Go can't compare counts as shared.
func shareSandbox(left, right []SandboxRunner) bool {
	for _, a := range left {
		for _, b := range right {
			if !reflect.ValueOf(a).Comparable() || !reflect.ValueOf(b).Comparable() || a == b {
				return true
			}
		}
	}
	return false
}

// sandboxesInUse returns the sandboxes that the agent's own tools may work in:
// its own, the one it got from its caller or the workflow, and those its tools
// were made with.
func (a *Agent) sandboxesInUse(ctx *Context) []SandboxRunner {
	var sandboxes []SandboxRunner
	if a.Sandbox != nil {
		sandboxes = append(sandboxes, a.Sandbox)
	}
	if inherited := ctx.Sandbox(); inherited != nil {
		sandboxes = append(sandboxes, inherited)
	}
	for _, tool := range a.Tools {
		if tool.sandbox != nil {
			sandboxes = append(sandboxes, tool.sandbox)
		}
	}
	return sandboxes
}

// groupToolCalls splits a reply's calls into groups that run one after another.
// The calls of a group run together. A call that must keep its place, such as
// one that asks a person or hands off, is a group of its own, so the calls
// before it have finished and those after it haven't started.
func (a *Agent) groupToolCalls(ctx *Context, calls []ToolCall, handoffs map[string]Handoff) [][]*toolCallRun {
	recorded := ctx.Metadata(durableActivationV1Capability) == "true"
	// Without a record for each call, a replay matches what tools do by the
	// order it happened in, and calls that overlap could swap places. A run
	// nobody hosts has no metadata, and nothing replays it.
	// A run that went without records earlier has steps matched that way.
	inOrder := (!recorded && len(ctx.invocation.Metadata) > 0) || ctx.invocation.mayHaveCheckpoints ||
		a.MaxParallelTools == 1
	idCounts := map[string]int{}
	for _, call := range calls {
		idCounts[call.ID]++
	}

	own := a.sandboxesInUse(ctx)
	var groups [][]*toolCallRun
	// open reports whether the next call may join the last group, and inUse the
	// sandboxes that group's agents bring.
	open := false
	var inUse []SandboxRunner
	for _, call := range calls {
		run := &toolCallRun{call: call}
		run.tool, run.found = a.lookupTool(call.Name)
		run.found = run.found && run.tool.Handler != nil

		var sandboxes []SandboxRunner
		overlaps := !inOrder
		if _, isHandoff := handoffs[call.Name]; isHandoff {
			overlaps = false
			run.recorded = recorded
		} else if run.found {
			run.recorded = toolTakesDurablePath(ctx, run.tool)
			if run.tool.agent != nil {
				use := run.tool.agent.nestedUse()
				sandboxes = use.sandboxes
				// An agent that works in this one's sandbox changes files the
				// other calls may read.
				overlaps = overlaps && use.canOverlap && !shareSandbox(sandboxes, own)
			} else {
				// The id names the record, so two calls that share one share a
				// record.
				overlaps = overlaps && !run.tool.DisableDurableActivation && !run.tool.runsInOrder &&
					(!recorded || idCounts[call.ID] == 1)
			}
		}

		if overlaps && open && !shareSandbox(inUse, sandboxes) {
			groups[len(groups)-1] = append(groups[len(groups)-1], run)
			inUse = append(inUse, sandboxes...)
			continue
		}
		groups = append(groups, []*toolCallRun{run})
		open, inUse = overlaps, sandboxes
	}
	return groups
}

// contextBesideOthers returns the context for a call that runs at the same time
// as others: a child agent it runs has its record key already, and sets its
// sandbox for itself only.
func (r *toolCallRun) contextBesideOthers(ctx *Context) *Context {
	if r.tool.agent == nil {
		return ctx
	}
	own := ctx.withParentCorrelationID(ctx.parentCID)
	own.ownSandbox = &sandboxSlot{sandbox: ctx.Sandbox()}
	// A call that can't start its agent takes no key, as when it runs alone.
	if _, err := requiredToolText(r.call.Arguments, "message"); err == nil &&
		ctx.Metadata(durableActivationV1Capability) == "true" && ctx.activationWriter != nil {
		own.childReservation = &childReservation{
			agent:     r.tool.agent,
			stableKey: ctx.nextActivationKey("child", r.tool.agent.Name),
		}
	}
	return own
}

// childActivationKey returns the key of the record target gets as a child of
// this run: the one reserved for it, once, or the next one.
func (c *Context) childActivationKey(target *Agent) string {
	if reserved := c.childReservation; reserved != nil && reserved.agent == target {
		c.childReservation = nil
		return reserved.stableKey
	}
	return c.nextActivationKey("child", target.Name)
}

func (r *toolCallRun) invoke(ctx *Context) {
	if !r.found {
		return
	}
	r.output, r.err = invokeAgentToolWithOptions(ctx, r.tool, r.call.ID, r.call.Arguments, agentToolCallOptions{
		toolCallID:      r.call.ID,
		iteration:       r.record.Iteration,
		recordedOutput:  &r.recordedOutput,
		failureIsResult: true,
	})
	r.duration = time.Since(r.startedAt)
}

// runToolCalls runs a group's calls together, at most limit at once unless it
// is 0. It passes each to starting right before it starts, in the order of the
// reply, and to finished as it ends. One call failing doesn't stop the others:
// a call cut short may have done its work, and a retry of the run couldn't tell.
func runToolCalls(ctx *Context, runs []*toolCallRun, limit int, starting, finished func(*toolCallRun)) {
	if len(runs) == 1 {
		starting(runs[0])
		runs[0].invoke(ctx)
		finished(runs[0])
		return
	}
	// Every key is taken before any call starts, so that neither the limit nor
	// how long a call takes can change one.
	contexts := make([]*Context, len(runs))
	for index, run := range runs {
		contexts[index] = run.contextBesideOthers(ctx)
	}
	done := make(chan *toolCallRun, len(runs))
	start := func(index int) {
		run := runs[index]
		starting(run)
		go func() {
			returned := false
			defer func() {
				if !returned {
					run.panicked = recover()
					run.exited = run.panicked == nil
				}
				done <- run
			}()
			run.invoke(contexts[index])
			returned = true
		}()
	}
	started := 0
	for ended := range runs {
		for started < len(runs) && (limit <= 0 || started-ended < limit) {
			start(started)
			started++
		}
		if run := <-done; !run.exited && run.panicked == nil {
			finished(run)
		}
	}
	// A panic in a tool belongs to the goroutine running the agent, where the
	// worker turns it into a failed run instead of losing the process.
	for _, run := range runs {
		if run.panicked != nil {
			panic(run.panicked)
		}
		if run.exited {
			runtime.Goexit()
		}
	}
}

// stopsRun reports whether the call's error ends the run instead of going to
// the model.
func (r *toolCallRun) stopsRun() bool {
	var unrecorded *unrecordedToolCallError
	return IsWaitingForUserInput(r.err) || errors.Is(r.err, ErrToolCannotPause) || errors.As(r.err, &unrecorded) ||
		// Nor may its model go on when a question couldn't be asked.
		errors.Is(r.err, ErrNondeterministicReplay)
}

// firstToolCallStop returns the call that stops the run, or nil. A pause
// outranks a failure: the run comes back to the failure afterwards.
func firstToolCallStop(runs []*toolCallRun) *toolCallRun {
	var first *toolCallRun
	for _, run := range runs {
		if IsWaitingForUserInput(run.err) {
			return run
		}
		if first == nil && run.stopsRun() {
			first = run
		}
	}
	return first
}
