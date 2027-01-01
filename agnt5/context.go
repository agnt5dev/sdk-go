package agnt5

import (
	"context"
	"slices"
	"sync"

	"github.com/agnt5dev/sdk-go/internal/goroutine"
)

type contextKey uint8

const (
	stateAuthorityContextKey contextKey = iota
	activationExecutionContextKey
	telemetryContextKey
	telemetryTraceIDContextKey
)

// Context is passed to Go component handlers.
type Context struct {
	context.Context

	invocation       Invocation
	stepAttempt      *int
	shared           *contextShared
	logger           *Logger
	projectID        string
	parentCID        string
	displayParentCID string
	runCID           string
	componentCID     string
	telemetry        *telemetry
	// managedAgent names the agent whose lifecycle is owned by the enclosing
	// durable CHILD activation record, so Agent.Run does not emit its own
	// agent.started/completed/failed for it.
	managedAgent string

	stateStore       StateStore
	checkpointWriter stepCheckpointWriter
	activationWriter stepActivationWriter
	// enclosingActivations lists the activations this context runs inside.
	// They cannot settle until the current code returns, so a wait for other
	// steps to finish must not count them.
	enclosingActivations []string
	// cannotPause is the error AskUser returns on this context, set inside a
	// durable tool call or delegated agent. Pausing there would leave that
	// activation open, and the resumed run would wait on it.
	cannotPause *ToolCannotPauseError
	nowReads    *nowReads
	// ownSandbox replaces the run's shared sandbox for an agent that runs
	// beside other tool calls.
	ownSandbox *sandboxSlot
	// childReservation is for the child agent started on this context itself,
	// so contexts made from it don't carry it.
	childReservation *childReservation
	body             *stepBody
	// triedAgain says that the step called with this context is run again when
	// the one around it is.
	triedAgain bool
	// earlierFailure is where in the journal the step around this context, or
	// one around that, failed on a version without durable steps.
	earlierFailure uint64
}

type contextShared struct {
	eventsMu       sync.Mutex
	events         []Event
	streamEmit     func(Event) error
	checkpointEmit func(Event) error
	managedAgent   string

	stateMu sync.Mutex
	state   *StateManager
	memory  *MemoryAccessor
	sandbox SandboxRunner

	stepMu      sync.Mutex
	stepCounts  map[activationCounter]int
	callsInside int
	// The steps that are tried again: what their tries have in common, how often
	// each was run again, and which was the first of one run under another key.
	tries    map[string]*stepTries
	again    map[string]innerAgain
	firstTry map[string]string
	// callsBefore is how many model calls and child agents the tries of a step
	// that failed made. A resumed run counts on from there, as the try it paused
	// in did.
	callsBefore map[activationCounter]int
	// ran has the attempts of each step's activations, by the first of them.
	ran map[string]map[string]uint32
	// runningAttempts has the attempt that each step with retries runs as, and
	// paused where a pause ended an attempt of one.
	runningAttempts map[string]uint32
	paused          map[string]pausedStep
	// triesCounted says that the run's last pause was made by a version that does this.
	triesCounted   bool
	completedSteps map[string][]byte
	earlier        earlierSteps
	// runtimeRecorded holds the completedSteps keys whose result the runtime
	// recorded as an activation, so a resumed run replays them from there.
	runtimeRecorded map[string]bool

	clock *runClock

	activity *activationActivity
	writes   activationWriteState

	// registry is the worker's component registry, so a workflow can read the
	// retry policy a function was registered with. Nil outside a worker.
	registry *Registry

	hitlMu sync.Mutex
	// userResponses holds the answers by their question's number in the run,
	// and questionIDs which question that is. An answer an earlier version
	// saved has no ID until it is known whose it is.
	userResponses    map[int]*string
	questionIDs      map[int]string
	latestAnswerRead bool
	questionsAsked   map[int]string
	// questionsWithin has the steps that each question in one with retries is
	// inside, by a hash of their scope.
	questionsWithin  map[int][]string
	answersUsed      map[int]bool
	questionsReached int
	stepMayHaveAsked bool
}

func newContext(parent context.Context, inv Invocation, checkpointWriter stepCheckpointWriter, projectID string, stores ...StateStore) *Context {
	if parent == nil {
		parent = context.Background()
	}
	var stateStore StateStore
	if len(stores) > 0 {
		stateStore = stores[0]
	}
	ctx := &Context{
		Context:    parent,
		invocation: inv,
		shared: &contextShared{
			stepCounts:      make(map[activationCounter]int),
			tries:           make(map[string]*stepTries),
			again:           make(map[string]innerAgain),
			firstTry:        make(map[string]string),
			callsBefore:     make(map[activationCounter]int),
			ran:             make(map[string]map[string]uint32),
			runningAttempts: make(map[string]uint32),
			paused:          make(map[string]pausedStep),
			completedSteps:  make(map[string][]byte),
			runtimeRecorded: make(map[string]bool),
			userResponses:   make(map[int]*string),
			questionIDs:     make(map[int]string),
			questionsAsked:  make(map[int]string),
			questionsWithin: make(map[int][]string),
			answersUsed:     make(map[int]bool),
			activity:        newActivationActivity(),
			clock:           newRunClock(inv),
		},
		projectID:        projectID,
		runCID:           runCorrelationIDFromRunID(inv.RunID),
		stateStore:       stateStore,
		checkpointWriter: checkpointWriter,
		nowReads:         &nowReads{},
		body:             &stepBody{},
	}
	if writer, ok := checkpointWriter.(stepActivationWriter); ok {
		ctx.activationWriter = &trackingActivationWriter{stepActivationWriter: writer, activity: ctx.shared.activity}
	}
	if inv.mayHaveCheckpoints {
		ctx.shared.earlier.workflowGoroutine = goroutine.ID()
	}
	ctx.loadReplayMetadata(inv.Metadata)
	ctx.logger = &Logger{ctx: ctx}
	return ctx
}

// InvocationID returns the runtime invocation ID.
func (c *Context) InvocationID() string {
	return c.invocation.ID
}

// RunID returns the run ID associated with this invocation.
func (c *Context) RunID() string {
	if c.invocation.RunID != "" {
		return c.invocation.RunID
	}
	return c.invocation.ID
}

// ComponentName returns the component being executed.
func (c *Context) ComponentName() string {
	return c.invocation.ComponentName
}

// ComponentType returns the component type being executed.
func (c *Context) ComponentType() ComponentType {
	return c.invocation.ComponentType
}

// Attempt returns the zero-based retry attempt number.
func (c *Context) Attempt() int {
	if c.stepAttempt != nil {
		return *c.stepAttempt
	}
	return c.invocation.Attempt
}

// Value preserves the embedded context chain while making active dispatch
// authority available to runtime-backed state stores, including through
// context.WithCancel/WithTimeout wrappers derived from this Context.
func (c *Context) Value(key any) any {
	if key == stateAuthorityContextKey {
		return c
	}
	return c.Context.Value(key)
}

// Metadata returns a single metadata value.
func (c *Context) Metadata(key string) string {
	return c.invocation.Metadata[key]
}

// MetadataMap returns a defensive copy of invocation metadata.
func (c *Context) MetadataMap() map[string]string {
	return cloneStringMap(c.invocation.Metadata)
}

// LeaseID returns the current dispatch lease ID, if any.
func (c *Context) LeaseID() string {
	return c.invocation.LeaseID
}

// IsStreaming reports whether this run has an active streaming listener.
func (c *Context) IsStreaming() bool {
	return c.invocation.IsStreaming
}

// Logger returns the run-scoped logger.
func (c *Context) Logger() *Logger {
	return c.logger
}

// State returns a run-scoped state accessor. The default implementation is an
// in-memory adapter so handlers can use the API before a runtime-backed adapter
// is configured.
func (c *Context) State() *StateManager {
	c.shared.stateMu.Lock()
	defer c.shared.stateMu.Unlock()
	if c.shared.state == nil {
		c.shared.state = NewStateManager(c.stateStore, StateScopeRun, c.RunID())
	}
	return c.shared.state
}

// Memory returns a session/user-aware memory accessor backed by State.
func (c *Context) Memory() *MemoryAccessor {
	c.shared.stateMu.Lock()
	defer c.shared.stateMu.Unlock()
	if c.shared.memory == nil {
		c.shared.memory = NewMemoryAccessor(c.stateStore, MemoryContext{
			RunID:     c.RunID(),
			SessionID: c.Metadata("session_id"),
			UserID:    c.Metadata("user_id"),
		})
	}
	return c.shared.memory
}

// SetSandbox attaches a sandbox runner to the context.
func (c *Context) SetSandbox(sandbox SandboxRunner) {
	c.shared.stateMu.Lock()
	defer c.shared.stateMu.Unlock()
	if c.ownSandbox != nil {
		c.ownSandbox.sandbox = sandbox
		return
	}
	c.shared.sandbox = sandbox
}

// Sandbox returns the context sandbox runner, if one was attached.
func (c *Context) Sandbox() SandboxRunner {
	c.shared.stateMu.Lock()
	defer c.shared.stateMu.Unlock()
	if c.ownSandbox != nil {
		return c.ownSandbox.sandbox
	}
	return c.shared.sandbox
}

// Emit delivers streaming events immediately when transport emitters are
// available; otherwise it buffers the event for the invocation flush.
func (c *Context) Emit(event Event) error {
	if event.RunID == "" {
		event.RunID = c.RunID()
	}
	if event.CorrelationID == "" {
		event.CorrelationID = newCorrelationID("event")
	}
	if event.ParentCorrelationID == "" {
		event.ParentCorrelationID = c.parentCorrelationID()
	}
	if c.IsStreaming() {
		if IsSSEOnlyEventType(event.Type) && c.shared.streamEmit != nil {
			if err := c.shared.streamEmit(event); err == nil {
				return nil
			}
		}
		if !IsSSEOnlyEventType(event.Type) && c.shared.checkpointEmit != nil {
			if err := c.shared.checkpointEmit(event); err == nil {
				return nil
			}
		}
	}
	c.shared.eventsMu.Lock()
	defer c.shared.eventsMu.Unlock()
	c.shared.events = append(c.shared.events, event)
	return nil
}

func (c *Context) setStreamEmitter(emitter func(Event) error) {
	c.shared.streamEmit = emitter
}

func (c *Context) setCheckpointEmitter(emitter func(Event) error) {
	c.shared.checkpointEmit = emitter
}

func (c *Context) setManagedAgent(name string) {
	c.shared.managedAgent = name
}

func (c *Context) setParentCorrelationID(correlationID string) {
	c.parentCID = correlationID
}

func (c *Context) setLifecycleCorrelationIDs(runCorrelationID, componentCorrelationID string) {
	if runCorrelationID != "" {
		c.runCID = runCorrelationID
	}
	if componentCorrelationID != "" {
		c.componentCID = componentCorrelationID
	}
}

func (c *Context) setTelemetry(telemetry *telemetry) {
	c.telemetry = telemetry
	c.Context = context.WithValue(c.Context, telemetryContextKey, &invocationTelemetry{telemetry: telemetry, invocationID: c.InvocationID(), runID: c.RunID()})
}

func (c *Context) runCorrelationID() string {
	if c.runCID != "" {
		return c.runCID
	}
	return runCorrelationIDFromRunID(c.RunID())
}

func (c *Context) componentCorrelationID() string {
	if c.componentCID != "" {
		return c.componentCID
	}
	return c.parentCID
}

func (c *Context) parentCorrelationID() string {
	return c.parentCID
}

func (c *Context) withParentCorrelationID(correlationID string) *Context {
	child := &Context{
		Context:          c.Context,
		invocation:       c.invocation,
		stepAttempt:      c.stepAttempt,
		shared:           c.shared,
		projectID:        c.projectID,
		parentCID:        correlationID,
		displayParentCID: c.displayParentCID,
		runCID:           c.runCID,
		componentCID:     c.componentCID,
		telemetry:        c.telemetry,
		managedAgent:     c.managedAgent,
		stateStore:       c.stateStore,
		checkpointWriter: c.checkpointWriter,
		activationWriter: c.activationWriter,

		enclosingActivations: c.enclosingActivations,
		cannotPause:          c.cannotPause,
		nowReads:             c.nowReads,
		ownSandbox:           c.ownSandbox,
		body:                 c.body,
		triedAgain:           c.triedAgain,
		earlierFailure:       c.earlierFailure,
	}
	child.logger = &Logger{ctx: child}
	return child
}

// withDisplayParentCorrelationID marks the journal record activations begun on
// the returned context are shown under. Agent iterations are events, not
// admitted activations, so they can never be a durable parent; this is the
// reader-only ancestry that keeps a model or tool call beneath its iteration.
func (c *Context) withDisplayParentCorrelationID(correlationID string) *Context {
	child := c.withParentCorrelationID(c.parentCID)
	child.displayParentCID = correlationID
	return child
}

func (c *Context) displayParentCorrelationID() string {
	return c.displayParentCID
}

// withActivationExecution scopes a durable activation: nested activations chain
// their parent_activation_id to it and events emitted inside it parent to the
// activation's journal record (the activation ID is the record correlation ID).
func (c *Context) withActivationExecution(execution ActivationExecution) *Context {
	child := c.withParentCorrelationID(execution.ActivationID)
	child.Context = context.WithValue(c.Context, activationExecutionContextKey, execution)
	// The admitted activation owns the work nested inside it: a tool's own model
	// call hangs off the tool, not off the iteration that described the tool.
	child.displayParentCID = ""
	child.enclosingActivations = append(slices.Clip(c.enclosingActivations), execution.ActivationID)
	child.nowReads = &nowReads{}
	child.triedAgain = false
	child.body = c.shared.inside(c.body, execution.ActivationID, execution.Attempt)
	return child
}

// ActivationFromContext returns the current durable activation and downstream key.
func ActivationFromContext(ctx context.Context) (ActivationExecution, bool) {
	if ctx == nil {
		return ActivationExecution{}, false
	}
	execution, ok := ctx.Value(activationExecutionContextKey).(ActivationExecution)
	return execution, ok
}

// Activation returns the current durable activation for this component context.
func (c *Context) Activation() (ActivationExecution, bool) {
	return ActivationFromContext(c)
}

func (c *Context) managesAgent(name string) bool {
	return c.shared.managedAgent != "" && c.shared.managedAgent == name
}

// Output emits an output.delta event.
func (c *Context) Output(delta string) {
	_ = c.Emit(Event{
		Type: EventTypeOutputDelta,
		Data: map[string]any{"content": delta},
	})
}

// Events returns a defensive copy of events emitted during invocation.
func (c *Context) Events() []Event {
	c.shared.eventsMu.Lock()
	defer c.shared.eventsMu.Unlock()
	out := make([]Event, len(c.shared.events))
	copy(out, c.shared.events)
	return out
}

func (c *Context) takeEvents() []Event {
	c.shared.eventsMu.Lock()
	defer c.shared.eventsMu.Unlock()
	events := c.shared.events
	c.shared.events = nil
	return events
}

func (c *Context) prependEvents(events []Event) {
	if len(events) == 0 {
		return
	}
	c.shared.eventsMu.Lock()
	c.shared.events = append(events, c.shared.events...)
	c.shared.eventsMu.Unlock()
}

// nextActivationKey numbers calls of one kind and name under their parent
// activation. A resumed run replays a finished parent without running what is
// inside it, so a count shared with other parents would shift their keys.
func (c *Context) nextActivationKey(kind, name string) string {
	namespace := kind + ":" + name
	c.shared.stepMu.Lock()
	defer c.shared.stepMu.Unlock()
	if c.body.failed {
		// A goroutine that outlived its try must not take a number of the next.
		namespace = "late-" + namespace
	}
	return namespace + ":" + intString(c.shared.nextCountLocked(parentActivationID(c), namespace))
}

func (c *Context) nextCount(parentID, namespace string) int {
	c.shared.stepMu.Lock()
	defer c.shared.stepMu.Unlock()
	return c.shared.nextCountLocked(parentID, namespace)
}

func (s *contextShared) nextCountLocked(parentID, namespace string) int {
	counter := activationCounter{parentID: parentID, namespace: namespace}
	count := s.stepCounts[counter]
	s.stepCounts[counter] = count + 1
	if parentID != "" {
		s.callsInside++
	}
	return count
}

func (c *Context) count(parentID, namespace string) int {
	c.shared.stepMu.Lock()
	defer c.shared.stepMu.Unlock()
	return c.shared.stepCounts[activationCounter{parentID: parentID, namespace: namespace}]
}

func (c *Context) countFrom(parentID, namespace string, next int) {
	c.shared.stepMu.Lock()
	defer c.shared.stepMu.Unlock()
	c.shared.stepCounts[activationCounter{parentID: parentID, namespace: namespace}] = next
}

type activationCounter struct{ parentID, namespace string }
