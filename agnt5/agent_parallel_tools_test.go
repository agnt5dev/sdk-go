package agnt5

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// replyModel asks for its calls, then answers with the results it was sent.
type replyModel struct{ calls []ToolCall }

func (m replyModel) Generate(_ context.Context, request GenerateRequest) (GenerateResponse, error) {
	var results []string
	for _, message := range request.Messages {
		if message.Role == MessageRoleTool {
			results = append(results, message.Content)
		}
	}
	if len(results) == 0 {
		return GenerateResponse{ToolCalls: m.calls}, nil
	}
	return GenerateResponse{Content: strings.Join(results, " | ")}, nil
}

func callsTo(name string, values ...string) []ToolCall {
	calls := make([]ToolCall, len(values))
	for index, value := range values {
		calls[index] = ToolCall{ID: "call-" + value, Name: name, Arguments: map[string]any{"x": value}}
	}
	return calls
}

// meeting returns a function that waits until size calls are in it at once.
func meeting(size int) func() error {
	var arrived sync.WaitGroup
	arrived.Add(size)
	everyone := make(chan struct{})
	go func() { arrived.Wait(); close(everyone) }()
	return func() error {
		arrived.Done()
		select {
		case <-everyone:
			return nil
		case <-time.After(2 * time.Second):
			return errors.New("the calls did not overlap")
		}
	}
}

func parallelTool(t *testing.T, name string, handler func(ctx context.Context, x string) (any, error), opts ...ToolOption) Tool {
	t.Helper()
	tool, err := NewTool(name, func(ctx context.Context, input map[string]any) (any, error) {
		x, _ := input["x"].(string)
		return handler(ctx, x)
	}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return tool
}

func parallelAgent(t *testing.T, name string, calls []ToolCall, opts ...AgentOption) *Agent {
	t.Helper()
	agent, err := NewAgent(name, append([]AgentOption{WithAgentModel(replyModel{calls})}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return agent
}

func echo(_ context.Context, x string) (any, error) { return x, nil }

func journalContext(writer stepCheckpointWriter) *Context {
	return newContext(context.Background(), newActivationTestContext(&recordingActivationWriter{}).invocation, writer, "project-1")
}

type callLog struct {
	mu      sync.Mutex
	entries []string
}

func (l *callLog) add(entry string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, entry)
}

func (l *callLog) sorted() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Sorted(slices.Values(l.entries))
}

func TestToolCallsOfOneReplyRunTogetherAndReachTheModelInCallOrder(t *testing.T) {
	for _, hosted := range []bool{true, false} {
		t.Run(fmt.Sprintf("hosted=%v", hosted), func(t *testing.T) {
			together := meeting(3)
			look := parallelTool(t, "look", func(_ context.Context, x string) (any, error) {
				if err := together(); err != nil {
					return nil, err
				}
				time.Sleep(map[string]time.Duration{"a": 30, "b": 15}[x] * time.Millisecond)
				return x, nil
			})
			agent := parallelAgent(t, "assistant", callsTo("look", "a", "b", "c"), WithAgentTools(look))
			var ctx *Context
			if hosted {
				ctx = journalContext(newReplayJournal())
			}
			result, err := agent.Run(ctx, AgentInput{Message: "go"})
			if err != nil {
				t.Fatal(err)
			}
			if result.Response != "a | b | c" {
				t.Fatalf("the model was sent %q", result.Response)
			}
			for index, want := range []string{"a", "b", "c"} {
				if got := result.ToolCallDetails[index].Result; got != want {
					t.Errorf("tool call %d is recorded with %v, want %q", index, got, want)
				}
			}
		})
	}
}

// losingJournal loses the reply to one tool's completion, before it is stored.
type losingJournal struct {
	*replayJournal
	lose string
}

func (j *losingJournal) CompleteActivation(ctx context.Context, request *pb.CompleteActivationRequest) (*pb.CompleteActivationResponse, error) {
	if j.lose != "" && request.GetActivationId() == activationID("project-1", "run-1", "", pb.ActivationKind_ACTIVATION_KIND_TOOL, j.lose) {
		return nil, errors.New("worker lost")
	}
	return j.replayJournal.CompleteActivation(ctx, request)
}

func TestReplacementWorkerRunsOnlyTheToolCallThatWasLost(t *testing.T) {
	log := &callLog{}
	look := parallelTool(t, "look", func(_ context.Context, x string) (any, error) { log.add(x); return x, nil })
	agent := parallelAgent(t, "assistant", callsTo("look", "a", "b", "c"), WithAgentTools(look))
	journal := &losingJournal{newReplayJournal(), "tool:look:call-b"}

	if _, err := agent.Run(journalContext(journal), AgentInput{Message: "go"}); err == nil {
		t.Fatal("the run carried on without a record of its tool call")
	}
	journal.lose = ""
	result, err := agent.Run(journalContext(journal), AgentInput{Message: "go"})
	if err != nil {
		t.Fatal(err)
	}
	if result.Response != "a | b | c" {
		t.Errorf("the model was sent %q", result.Response)
	}
	if got := log.sorted(); !slices.Equal(got, []string{"a", "b", "b", "c"}) {
		t.Errorf("the tool ran for %v", got)
	}
}

func TestOneFailedToolCallLeavesTheOthersTheirResults(t *testing.T) {
	together := meeting(2)
	look := parallelTool(t, "look", func(_ context.Context, x string) (any, error) {
		if err := together(); err != nil {
			return nil, err
		}
		if x == "a" {
			return nil, errors.New("no such page")
		}
		return x, nil
	})
	agent := parallelAgent(t, "assistant", callsTo("look", "a", "b"), WithAgentTools(look))
	result, err := agent.Run(journalContext(newReplayJournal()), AgentInput{Message: "go"})
	if err != nil {
		t.Fatal(err)
	}
	if result.Response != "Error: no such page | b" {
		t.Fatalf("the model was sent %q", result.Response)
	}
}

// orderedJournal delays starting the child whose input contains slow, and
// remembers which key each child got.
type orderedJournal struct {
	*replayJournal
	mu   sync.Mutex
	slow string
	keys map[string]string
}

func (j *orderedJournal) BeginActivation(ctx context.Context, request *pb.BeginActivationRequest) (*pb.BeginActivationResponse, error) {
	if request.GetKind() == pb.ActivationKind_ACTIVATION_KIND_CHILD {
		input := string(request.GetInputData())
		if strings.Contains(input, j.slow) {
			time.Sleep(20 * time.Millisecond)
		}
		j.mu.Lock()
		for _, topic := range []string{"cats", "dogs"} {
			if strings.Contains(input, topic) {
				j.keys[topic] += request.GetStableKey() + " "
			}
		}
		j.mu.Unlock()
	}
	return j.replayJournal.BeginActivation(ctx, request)
}

func TestTwoCallsToOneAgentKeepTheirKeysWhicheverStartsFirst(t *testing.T) {
	log := &callLog{}
	specialistTool := parallelTool(t, "answer", func(context.Context, string) (any, error) { log.add("answer"); return "ok", nil })
	specialist := parallelAgent(t, "specialist", callsTo("answer", "q"), WithAgentTools(specialistTool))
	calls := []ToolCall{
		{ID: "1", Name: "ask_specialist", Arguments: map[string]any{"message": "cats"}},
		{ID: "2", Name: "ask_specialist", Arguments: map[string]any{"message": "dogs"}},
	}
	parent := parallelAgent(t, "parent", calls, WithAgentTools(specialist.AsTool()))
	journal := &orderedJournal{replayJournal: newReplayJournal(), keys: map[string]string{}}
	for _, slow := range []string{"cats", "dogs"} {
		journal.slow = slow
		result, err := parent.Run(journalContext(journal), AgentInput{Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		if result.Response != "ok | ok" {
			t.Fatalf("the model was sent %q", result.Response)
		}
	}
	want := map[string]string{"cats": "child:specialist:0 child:specialist:0 ", "dogs": "child:specialist:1 child:specialist:1 "}
	if !reflect.DeepEqual(journal.keys, want) {
		t.Errorf("children were recorded as %v, want %v", journal.keys, want)
	}
	if got := log.sorted(); len(got) != 2 {
		t.Errorf("the specialists ran %d times, want 2", len(got))
	}
}

func TestToolCallsStopAtAHandoffAndFinishBeforeIt(t *testing.T) {
	log := &callLog{}
	look := parallelTool(t, "look", func(_ context.Context, x string) (any, error) {
		time.Sleep(5 * time.Millisecond)
		log.add(x)
		return x, nil
	})
	writer := parallelAgent(t, "writer", callsTo("look", "inner"), WithAgentTools(look))
	handoff, err := NewHandoff(writer)
	if err != nil {
		t.Fatal(err)
	}
	calls := append(callsTo("look", "a"), ToolCall{ID: "h", Name: handoff.ToolName, Arguments: map[string]any{"message": "go"}})
	calls = append(calls, callsTo("look", "b")...)
	router := parallelAgent(t, "router", calls, WithAgentTools(look), WithAgentHandoffs(handoff))
	result, err := router.Run(journalContext(newReplayJournal()), AgentInput{Message: "go"})
	if err != nil {
		t.Fatal(err)
	}
	if result.HandoffTo != "writer" || !slices.Equal(log.entries, []string{"a", "inner"}) {
		t.Fatalf("handed off to %q after %v", result.HandoffTo, log.entries)
	}
}

type namedSandbox struct {
	SandboxRunner
	name string
}

func TestAgentsRunningTogetherKeepTheirOwnSandbox(t *testing.T) {
	together := meeting(2)
	which := parallelTool(t, "which", func(ctx context.Context, _ string) (any, error) {
		if err := together(); err != nil {
			return nil, err
		}
		return ctx.(*Context).Sandbox().(*namedSandbox).name, nil
	})
	child := func(name string) Tool {
		return parallelAgent(t, name, callsTo("which", "q"), WithAgentTools(which), WithAgentSandbox(&namedSandbox{name: "box-" + name})).AsTool()
	}
	calls := []ToolCall{
		{ID: "1", Name: "ask_left", Arguments: map[string]any{"message": "go"}},
		{ID: "2", Name: "ask_right", Arguments: map[string]any{"message": "go"}},
	}
	parent := parallelAgent(t, "parent", calls, WithAgentTools(child("left"), child("right")))
	result, err := parent.Run(journalContext(newReplayJournal()), AgentInput{Message: "go"})
	if err != nil {
		t.Fatal(err)
	}
	if result.Response != "box-left | box-right" {
		t.Fatalf("the agents worked in %q", result.Response)
	}
}

func TestPanicInOneToolCallReachesTheAgentsCallerAfterTheOthersFinish(t *testing.T) {
	log := &callLog{}
	look := parallelTool(t, "look", func(_ context.Context, x string) (any, error) {
		if x == "a" {
			panic("broken tool")
		}
		time.Sleep(5 * time.Millisecond)
		log.add(x)
		return x, nil
	})
	agent := parallelAgent(t, "assistant", callsTo("look", "a", "b"), WithAgentTools(look))
	defer func() {
		if recovered := recover(); recovered != "broken tool" {
			t.Errorf("recovered %v", recovered)
		}
		if got := log.sorted(); !slices.Equal(got, []string{"b"}) {
			t.Errorf("finished calls: %v", got)
		}
	}()
	_, _ = agent.Run(journalContext(newReplayJournal()), AgentInput{Message: "go"})
}

func TestGroupToolCalls(t *testing.T) {
	plain := func(name string, opts ...ToolOption) Tool { return parallelTool(t, name, echo, opts...) }
	child := func(name string, opts ...AgentOption) Tool {
		return parallelAgent(t, name, nil, opts...).AsTool(func(tool *Tool) { tool.Name = name })
	}
	sandboxTools, err := SandboxTools(&namedSandbox{})
	if err != nil {
		t.Fatal(err)
	}
	shared := &namedSandbox{name: "shared"}
	insideShared := newContext(context.Background(), Invocation{ID: "i"}, nil, "")
	insideShared.SetSandbox(shared)
	sharedTools, err := SandboxTools(shared)
	if err != nil {
		t.Fatal(err)
	}
	loader := func(resourcesDir string, sandbox SandboxRunner) Tool {
		tool, err := NewLoadSkillTool(map[string]Skill{"s": {Name: "s", ResourcesDir: resourcesDir}}, sandbox)
		if err != nil {
			t.Fatal(err)
		}
		return tool
	}
	unrecordedHost := newContext(context.Background(), Invocation{ID: "i", Metadata: map[string]string{"project_id": "p"}}, nil, "")
	recorded := journalContext(newReplayJournal())
	for _, test := range []struct {
		name    string
		tools   []Tool
		sandbox SandboxRunner
		ctx     *Context
		ids     []string
		want    string
	}{
		{name: "plain tools", tools: []Tool{plain("a"), plain("b")}, want: "a b"},
		{name: "a tool that may pause", tools: []Tool{plain("a"), plain("b", WithoutDurableToolActivation()), plain("c"), plain("d")}, want: "a, b, c d"},
		{name: "agents", tools: []Tool{child("a"), child("b"), plain("c")}, want: "a b c"},
		{name: "an agent that may pause", tools: []Tool{child("a"), child("b", WithAgentTools(AskUserTool()))}, want: "a, b"},
		{name: "an agent whose agent may pause", tools: []Tool{child("a"), child("b", WithAgentTools(child("c", WithAgentTools(AskUserTool()))))}, want: "a, b"},
		{name: "sandbox tools", tools: sandboxTools, want: "sandbox_execute_code, sandbox_write_file, sandbox_read_file sandbox_list_files"},
		{name: "an agent in its caller's workspace", tools: []Tool{child("a"), child("b", WithAgentTools(sandboxTools...))}, want: "a, b"},
		{name: "agents with their own sandboxes", tools: []Tool{child("a", WithAgentSandbox(&namedSandbox{name: "1"})), child("b", WithAgentSandbox(&namedSandbox{name: "2"}))}, want: "a b"},
		{name: "agents sharing a sandbox", tools: []Tool{child("a", WithAgentSandbox(shared)), child("b", WithAgentSandbox(shared))}, want: "a, b"},
		{name: "an agent with its caller's sandbox", tools: []Tool{plain("a"), child("b", WithAgentSandbox(shared))}, sandbox: shared, want: "a, b"},
		{name: "an agent with the sandbox its caller inherited", tools: []Tool{plain("a"), child("b", WithAgentSandbox(shared))}, ctx: insideShared, want: "a, b"},
		{name: "an agent with the sandbox of its caller's tools", tools: []Tool{sharedTools[2], child("b", WithAgentSandbox(shared))}, want: "sandbox_read_file, b"},
		{name: "agents whose tools share a sandbox", tools: []Tool{
			child("a", WithAgentSandbox(&namedSandbox{name: "1"}), WithAgentTools(sharedTools...)),
			child("b", WithAgentSandbox(&namedSandbox{name: "2"}), WithAgentTools(sharedTools...)),
		}, want: "a, b"},
		{name: "an agent whose skill puts files in its caller's sandbox", tools: []Tool{
			plain("a"), child("b", WithAgentSandbox(&namedSandbox{name: "1"}), WithAgentTools(loader("dir", shared))),
		}, sandbox: shared, want: "a, b"},
		{name: "a skill with files", tools: []Tool{loader("dir", shared), plain("a")}, want: "load_skill, a"},
		{name: "a skill without files", tools: []Tool{loader("", shared), plain("a")}, want: "load_skill a"},
		{name: "a skill and no sandbox", tools: []Tool{loader("dir", nil), plain("a")}, want: "load_skill a"},
		{name: "a repeated id", tools: []Tool{plain("a"), plain("b")}, ctx: recorded, ids: []string{"same", "same"}, want: "a, b"},
		{name: "a hosted run without records", tools: []Tool{plain("a"), plain("b")}, ctx: unrecordedHost, want: "a, b"},
	} {
		t.Run(test.name, func(t *testing.T) {
			agent := parallelAgent(t, "caller", nil, WithAgentTools(test.tools...))
			agent.Sandbox = test.sandbox
			ctx := test.ctx
			if ctx == nil {
				ctx = newContext(context.Background(), Invocation{ID: "i"}, nil, "")
			}
			var calls []ToolCall
			for index, tool := range test.tools {
				id := tool.Name
				if test.ids != nil {
					id = test.ids[index]
				}
				calls = append(calls, ToolCall{ID: id, Name: tool.Name})
			}
			var groups []string
			for _, group := range agent.groupToolCalls(ctx, calls, nil) {
				var names []string
				for _, run := range group {
					names = append(names, run.call.Name)
				}
				groups = append(groups, strings.Join(names, " "))
			}
			if got := strings.Join(groups, ", "); got != test.want {
				t.Errorf("grouped as %q, want %q", got, test.want)
			}
		})
	}
}

// versionedState refuses a write that didn't read the latest version, as the
// runtime does. Reading takes time, so reads made at once see the same version.
type versionedState struct {
	pb.EngineServiceClient
	mu      sync.Mutex
	version int64
	state   []byte
}

func (s *versionedState) GetEntityState(context.Context, *pb.GetEntityStateRequest, ...grpc.CallOption) (*pb.GetEntityStateResponse, error) {
	time.Sleep(time.Millisecond)
	s.mu.Lock()
	defer s.mu.Unlock()
	return &pb.GetEntityStateResponse{Found: s.version > 0, Version: s.version, StateJson: s.state}, nil
}

func (s *versionedState) PutEntityState(_ context.Context, request *pb.PutEntityStateRequest, _ ...grpc.CallOption) (*pb.PutEntityStateResponse, error) {
	time.Sleep(time.Millisecond)
	s.mu.Lock()
	defer s.mu.Unlock()
	if request.GetExpectedVersion() != s.version {
		return nil, status.Error(codes.FailedPrecondition, "version conflict: another write came first")
	}
	s.version++
	s.state = request.GetStateJson()
	return &pb.PutEntityStateResponse{NewVersion: s.version}, nil
}

// savingContext is of a run whose saved state is in the runtime.
func savingContext(client pb.EngineServiceClient) *Context {
	invocation := newActivationTestContext(&recordingActivationWriter{}).invocation
	invocation.Metadata["worker_id"] = "worker-1"
	invocation.Metadata["session_id"] = "chat-1"
	store := newEngineStateStore(client, "project-1").(*engineStateStore).forInvocation()
	return newContext(context.Background(), invocation, newReplayJournal(), "project-1", store)
}

func TestToolCallsThatRunTogetherEachKeepWhatTheySave(t *testing.T) {
	values := []string{"a", "b", "c", "d", "e"}
	for name, test := range map[string]struct {
		save func(ctx *Context, x string) error
		read func(ctx *Context) ([]string, error)
	}{
		"state": {
			save: func(ctx *Context, x string) error { return ctx.State().Set(ctx, x, true) },
			read: func(ctx *Context) ([]string, error) {
				saved, err := ctx.State().List(ctx)
				return slices.Collect(maps.Keys(saved)), err
			},
		},
		"conversation": {
			save: func(ctx *Context, x string) error {
				return ctx.Memory().Conversation().Append(ctx, MemoryMessage{Role: "user", Content: x})
			},
			read: func(ctx *Context) ([]string, error) {
				messages, err := ctx.Memory().Conversation().Messages(ctx)
				var saved []string
				for _, message := range messages {
					saved = append(saved, message.Content)
				}
				return saved, err
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				save := parallelTool(t, "save", func(ctx context.Context, x string) (any, error) {
					return x, test.save(ctx.(*Context), x)
				})
				ctx := savingContext(&versionedState{})
				result, err := parallelAgent(t, "assistant", callsTo("save", values...), WithAgentTools(save)).Run(ctx, AgentInput{Message: "go"})
				if err != nil {
					t.Fatal(err)
				}
				for _, call := range result.ToolCallDetails {
					if call.Error != "" {
						t.Errorf("saving %v failed: %s", call.Arguments["x"], call.Error)
					}
				}
				saved, err := test.read(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if slices.Sort(saved); !slices.Equal(saved, values) {
					t.Errorf("saved %v, want %v", saved, values)
				}
			})
		})
	}
}

// A run that began on a version without durable steps numbered the steps inside
// its tools in the order the tools ran.
func TestAnUpgradedRunKeepsTheStepsThatItsToolCallsFinished(t *testing.T) {
	runtime := newJournalRuntime()
	runtime.save("step:work:0", checkpointCreated, []byte(`"did a"`))
	runtime.save("step:work:1", checkpointCreated, []byte(`"did b"`))
	look := parallelTool(t, "look", func(ctx context.Context, x string) (any, error) {
		return Step(ctx.(*Context), "work", func(*Context) (string, error) { return "did " + x + " again", nil })
	})
	result, err := parallelAgent(t, "assistant", callsTo("look", "a", "b"), WithAgentTools(look)).Run(continuedRun(runtime), AgentInput{Message: "go"})
	if err != nil {
		t.Fatal(err)
	}
	if result.Response != "did a | did b" {
		t.Fatalf("the model was sent %q", result.Response)
	}
}

func TestMaxParallelToolsLimitsHowManyCallsRunAtOnce(t *testing.T) {
	calls := callsTo("look", "a", "b", "c", "d", "e")
	for limit, rounds := range map[int]int{0: 1, 1: 5, 2: 3, 4: 2, 9: 1} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				look := parallelTool(t, "look", func(_ context.Context, x string) (any, error) { time.Sleep(time.Second); return x, nil })
				agent := parallelAgent(t, "assistant", calls, WithAgentTools(look), WithAgentMaxParallelTools(limit))
				ctx, began := newContext(context.Background(), Invocation{ID: "i"}, nil, ""), time.Now()
				result, err := agent.Run(ctx, AgentInput{Message: "go"})
				if err != nil {
					t.Fatal(err)
				}
				if took := time.Since(began); took != time.Duration(rounds)*time.Second {
					t.Errorf("five calls of 1 s took %s, want %d s", took, rounds)
				}
				if result.Response != "a | b | c | d | e" {
					t.Errorf("the model was sent %q", result.Response)
				}
				var started []string
				for _, event := range ctx.Events() {
					if data, ok := event.Data.(map[string]any); ok && event.Type == "tool_call.started" {
						started = append(started, data["tool_call_id"].(string))
					}
					if data, ok := event.Data.(map[string]any); ok && event.Type == "tool_call.completed" && data["duration_ms"] != int64(1000) {
						t.Errorf("a call of 1 s is reported with %v ms", data["duration_ms"])
					}
				}
				if want := []string{"call-a", "call-b", "call-c", "call-d", "call-e"}; !slices.Equal(started, want) {
					t.Errorf("calls started as %v, want %v", started, want)
				}
			})
		})
	}
}

func TestWithOneToolCallAtATimeAnErrorThatStopsTheRunKeepsLaterCallsFromStarting(t *testing.T) {
	log := &callLog{}
	look := parallelTool(t, "look", func(ctx context.Context, x string) (any, error) {
		log.add(x)
		if x == "b" {
			return ctx.(*Context).AskUser(UserInputRequest{Prompt: "Go on?"})
		}
		return x, nil
	})
	agent := parallelAgent(t, "assistant", callsTo("look", "a", "b", "c"), WithAgentTools(look), WithAgentMaxParallelTools(1))
	if _, err := agent.Run(journalContext(newReplayJournal()), AgentInput{Message: "go"}); !errors.Is(err, ErrToolCannotPause) {
		t.Fatalf("error = %v", err)
	}
	if !slices.Equal(log.entries, []string{"a", "b"}) {
		t.Errorf("the tool ran for %v", log.entries)
	}
}

func TestChangingMaxParallelToolsBetweenAttemptsKeepsEveryKey(t *testing.T) {
	log := &callLog{}
	look := parallelTool(t, "look", func(_ context.Context, x string) (any, error) { log.add(x); return x, nil })
	specialist := parallelAgent(t, "specialist", callsTo("look", "inner"), WithAgentTools(look))
	ask := func(id, message string) ToolCall {
		return ToolCall{ID: id, Name: "ask_specialist", Arguments: map[string]any{"message": message}}
	}
	calls := []ToolCall{ask("1", "cats"), callsTo("look", "a")[0], ask("2", ""), ask("3", "dogs"), callsTo("look", "b")[0], ask("4", "birds")}
	for _, limits := range [][]int{{0, 1, 2}, {1, 2, 0}, {2, 0, 1}} {
		t.Run(fmt.Sprint(limits), func(t *testing.T) {
			log.entries = nil
			journal := &losingJournal{newReplayJournal(), "tool:look:call-b"}
			for attempt, limit := range limits {
				parent := parallelAgent(t, "parent", calls, WithAgentTools(look, specialist.AsTool()), WithAgentMaxParallelTools(limit))
				result, err := parent.Run(journalContext(journal), AgentInput{Message: "go"})
				if attempt == 0 {
					if err == nil {
						t.Fatal("the run carried on without a record of its tool call")
					}
					journal.lose = ""
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				if want := `inner | a | Error: agnt5: "message" must be a non-empty string | inner | b | inner`; result.Response != want {
					t.Fatalf("the model was sent %q, want %q", result.Response, want)
				}
			}
			if got, want := log.sorted(), []string{"a", "b", "b", "inner", "inner", "inner"}; !slices.Equal(got, want) {
				t.Errorf("the tool ran for %v, want %v", got, want)
			}
		})
	}
}

func TestNewAgentRefusesANegativeMaxParallelTools(t *testing.T) {
	_, err := NewAgent("assistant", WithAgentModel(replyModel{}), WithAgentMaxParallelTools(-1))
	if err == nil || !strings.Contains(err.Error(), "MaxParallelTools") {
		t.Fatalf("error = %v", err)
	}
}

// Two questions at once would be numbered in either order, and one could get
// the other's answer.
func TestTwoOrdinaryToolsNeverAskAtOnce(t *testing.T) {
	for _, recorded := range []bool{true, false} {
		t.Run(fmt.Sprintf("recorded=%v", recorded), func(t *testing.T) {
			log := &callLog{}
			ask := parallelTool(t, "ask", func(ctx context.Context, x string) (any, error) {
				log.add(x)
				return ctx.(*Context).AskUser(UserInputRequest{Prompt: x})
			})
			ctx := journalContext(newReplayJournal())
			want, wantAsked, wantRan := ErrToolCannotPause, 0, []string{"a", "b"}
			if !recorded {
				delete(ctx.invocation.Metadata, durableActivationV1Capability)
				want, wantAsked, wantRan = nil, 1, []string{"a"}
			}
			_, err := parallelAgent(t, "assistant", callsTo("ask", "a", "b"), WithAgentTools(ask)).Run(ctx, AgentInput{Message: "go"})
			if want == nil && !IsWaitingForUserInput(err) || want != nil && !errors.Is(err, want) {
				t.Fatalf("error = %v", err)
			}
			asked := 0
			for _, event := range ctx.Events() {
				if event.Type == "approval.requested" {
					asked++
				}
			}
			if asked != wantAsked || !slices.Equal(log.sorted(), wantRan) {
				t.Errorf("%d questions asked by %v, want %d by %v", asked, log.sorted(), wantAsked, wantRan)
			}
		})
	}
}
