package agnt5

import "time"

// ComponentType identifies the kind of component registered with a worker.
type ComponentType string

const (
	ComponentTypeRun      ComponentType = "run"
	ComponentTypeFunction ComponentType = "function"
	ComponentTypeWorkflow ComponentType = "workflow"
	ComponentTypeAgent    ComponentType = "agent"
	ComponentTypeTool     ComponentType = "tool"
	ComponentTypeMCP      ComponentType = "mcp"
	ComponentTypeEntity   ComponentType = "entity"
	ComponentTypeScorer   ComponentType = "scorer"
	ComponentTypeChat     ComponentType = "chat"
)

// WorkerMode controls how the worker receives assignments from the runtime.
type WorkerMode string

const (
	WorkerModePush WorkerMode = "push"
	WorkerModePull WorkerMode = "pull"
)

// DurableActivationMode controls worker startup against mixed runtime versions.
type DurableActivationMode string

const (
	DurableActivationDisabled  DurableActivationMode = "disabled"
	DurableActivationPreferred DurableActivationMode = "preferred"
	DurableActivationRequired  DurableActivationMode = "required"
)

// DurableActivationStatus reports the negotiated durability state.
type DurableActivationStatus struct {
	Mode     DurableActivationMode
	Enabled  bool
	Degraded bool
	Reason   string
}

// Invocation contains the runtime data needed to execute one component.
type Invocation struct {
	ID             string
	RunID          string
	ComponentName  string
	ComponentType  ComponentType
	Input          []byte
	Attempt        int
	Metadata       map[string]string
	LeaseID        string
	IsStreaming    bool
	StreamFallback bool

	// nothingRecorded is set only from a pull job assignment the runtime
	// marked as having no activation recorded. Metadata can't set it: a
	// pushed request's metadata is the caller's own.
	nothingRecorded bool
	// arrivedAt is when the worker received the invocation, which is when the
	// time the runtime sent with it was the run's.
	arrivedAt time.Time
	// runStartCommitted is set once this attempt's run.started is on the
	// journal, so the dispatch doesn't write another.
	runStartCommitted bool
	// durableRefusal is why the worker can't record steps or pauses, although
	// the runtime can. Empty when it can, or when the runtime can't either.
	durableRefusal string
	// mayHaveCheckpoints says an earlier attempt may have run before this
	// worker could use durable steps, and saved its steps as checkpoints.
	mayHaveCheckpoints bool
	// noCheckpoints says that none did, so that the run's pauses tell the
	// worker that continues it.
	noCheckpoints bool
}

// continued reports whether the run ran before: it is a retry, or it was
// resumed by an answer or by a sleep's timer. The runtime drops the answer when
// a later timer fires, so the timer has to count by itself.
func (inv Invocation) continued() bool {
	_, answered := inv.Metadata["user_response"]
	_, slept := inv.Metadata["timer_key"]
	return inv.Attempt > 0 || answered || slept
}

// InvocationResult is the language-local result of executing a component.
type InvocationResult struct {
	Output   []byte
	Metadata map[string]string
	LeaseID  string
	Events   []Event
}

// TriggerSpec declares a runtime trigger attached to a component registration.
type TriggerSpec struct {
	TriggerID        string `json:"trigger_id,omitempty"`
	TriggerType      string `json:"trigger_type"`
	EventName        string `json:"event_name,omitempty"`
	FilterExpression string `json:"filter_expression,omitempty"`
	InputMapping     string `json:"input_mapping,omitempty"`
	BatchWindowMS    int64  `json:"batch_window_ms,omitempty"`
	DelayExpression  string `json:"delay_expression,omitempty"`
}

// ComponentInfo is the SDK-local registration descriptor. Transport adapters
// convert this shape to the runtime protobuf ComponentInfo.
type ComponentInfo struct {
	Name         string
	Type         ComponentType
	InputSchema  map[string]any
	OutputSchema map[string]any
	Config       map[string]string
	Metadata     map[string]string
	Triggers     []TriggerSpec
}
