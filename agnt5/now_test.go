package agnt5

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// runTimeNS is a time the runtime could send, and runTimeRead what a run reads
// at that instant: the same, cut to the millisecond.
const (
	runTimeNS   = "1800000000123456789"
	runTimeRead = "1800000000123000000"
)

// testClock stands in for the machine's clock and the steady one.
type testClock struct {
	wall   time.Time
	steady time.Duration
}

func (c *testClock) on(ctx *Context) *Context {
	ctx.shared.clock.wall = func() time.Time { return c.wall }
	ctx.shared.clock.sinceArrival = func() time.Duration { return c.steady }
	return ctx
}

// nowContext is a dispatch of one durable run, handed runTime when it isn't "".
func nowContext(j *declaredJournal, runTime string) *Context {
	ctx := declaredContext(j, "run-1")
	metadata := ctx.MetadataMap()
	if runTime != "" {
		metadata["run_time_ns"] = runTime
	}
	invocation := ctx.invocation
	invocation.Metadata = metadata
	return newContext(context.Background(), invocation, j, "project-1")
}

func mustNow(t *testing.T, ctx *Context) time.Time {
	t.Helper()
	now, err := ctx.Now()
	if err != nil {
		t.Fatalf("now: %v", err)
	}
	return now
}

func beginKeys(j *declaredJournal) []string {
	keys := make([]string, 0, len(j.begins))
	for _, begin := range j.begins {
		keys = append(keys, begin.GetStableKey())
	}
	return keys
}

func timeOf(t *testing.T, ns string) time.Time {
	t.Helper()
	value, err := strconv.ParseInt(ns, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return time.Unix(0, value).UTC()
}

func TestNowReadsToTheMillisecondAndRecordsByPosition(t *testing.T) {
	j := newDeclaredJournal()
	clock := &testClock{}
	ctx := clock.on(nowContext(j, runTimeNS))

	first := mustNow(t, ctx)
	clock.steady = 1500 * time.Millisecond
	second := mustNow(t, ctx)

	if want := timeOf(t, runTimeRead); !first.Equal(want) || first.Location() != time.UTC {
		t.Fatalf("first = %v, want %v in UTC", first, want)
	}
	if got := second.Sub(first); got != 1500*time.Millisecond {
		t.Fatalf("second is %v after the first", got)
	}
	if keys := beginKeys(j); !reflect.DeepEqual(keys, []string{"now:clock:0", "now:clock:1"}) {
		t.Fatalf("keys = %v", keys)
	}
	begin := j.begins[0]
	if begin.GetKind() != pb.ActivationKind_ACTIVATION_KIND_STEP ||
		begin.GetRecoveryPolicy() != pb.ActivationRecoveryPolicy_ACTIVATION_RECOVERY_POLICY_DURABLE_STEPS ||
		begin.GetDisplayName() != "now" {
		t.Fatalf("begin = %v", begin)
	}
	output, err := inlineActivationBytes(j.completions[0].GetOutput())
	if err != nil || string(output) != `"`+runTimeRead+`"` {
		t.Fatalf("recorded %s, %v", output, err)
	}
}

func TestNowReadsTheRecordedTimesAgainOnARetry(t *testing.T) {
	j := newDeclaredJournal()
	clock := &testClock{}
	ctx := clock.on(nowContext(j, runTimeNS))
	first := mustNow(t, ctx)
	clock.steady = time.Second
	second := mustNow(t, ctx)

	later := &testClock{steady: time.Hour}
	retry := later.on(nowContext(j, "1800000999000000000"))
	if got := mustNow(t, retry); !got.Equal(first) {
		t.Fatalf("first = %v on a retry, want %v", got, first)
	}
	if got := mustNow(t, retry); !got.Equal(second) {
		t.Fatalf("second = %v on a retry, want %v", got, second)
	}
	if len(j.completions) != 2 {
		t.Fatalf("a retry recorded %d times", len(j.completions)-2)
	}
}

func TestNowNeverGoesBack(t *testing.T) {
	t.Run("after a replayed time later than the clock", func(t *testing.T) {
		j := newDeclaredJournal()
		first := mustNow(t, (&testClock{}).on(nowContext(j, runTimeNS)))
		retry := (&testClock{}).on(nowContext(j, "1700000000000000000"))
		mustNow(t, retry)
		if got := mustNow(t, retry); !got.Equal(first) {
			t.Fatalf("read %v after %v", got, first)
		}
	})
	t.Run("when the machine's clock is set back", func(t *testing.T) {
		clock := &testClock{wall: time.UnixMilli(1_800_000_000_000)}
		ctx := clock.on(nowContext(newDeclaredJournal(), ""))
		first := mustNow(t, ctx)
		clock.wall = clock.wall.Add(-time.Hour)
		if got := mustNow(t, ctx); !got.Equal(first) {
			t.Fatalf("read %v after %v", got, first)
		}
	})
}

func TestNowUsesOnlyAWholeRunTime(t *testing.T) {
	wall := time.UnixMilli(1_750_000_000_000)
	for _, tc := range []struct {
		value string
		want  time.Time
	}{
		{runTimeNS, timeOf(t, runTimeRead)},
		{"", wall}, {"soon", wall}, {"-5", wall}, {"+5", wall}, {" 5", wall}, {"1_000", wall}, {"1.5", wall},
		{"٣", wall}, {"9223372036854775808", wall}, {"00000000000000000005", wall},
	} {
		ctx := (&testClock{wall: wall}).on(nowContext(newDeclaredJournal(), tc.value))
		if got := mustNow(t, ctx); !got.Equal(tc.want) {
			t.Errorf("run time %q read as %v, want %v", tc.value, got, tc.want)
		}
	}
}

func TestNowCountsFromWhenTheRunArrived(t *testing.T) {
	invocation := invocationFromDispatch(&pb.DispatchComponentRequest{InvocationId: "run-1", Metadata: map[string]string{"run_time_ns": runTimeNS}})
	if invocation.arrivedAt.IsZero() {
		t.Fatal("a dispatch doesn't note when it arrived")
	}
	invocation.arrivedAt = invocation.arrivedAt.Add(-time.Hour)
	ctx := newContext(context.Background(), invocation, nil, "")
	if got := mustNow(t, ctx).Sub(timeOf(t, runTimeRead)); got < time.Hour || got > time.Hour+time.Minute {
		t.Fatalf("read %v after the run's time, want about an hour", got)
	}
}

func TestNowDoesNotRenumberOtherSteps(t *testing.T) {
	j := newDeclaredJournal()
	ctx := nowContext(j, runTimeNS)
	step := func() {
		if _, err := Step(ctx, "load", func(*Context) (int, error) { return 1, nil }); err != nil {
			t.Fatal(err)
		}
	}
	step()
	mustNow(t, ctx)
	step()
	if keys := beginKeys(j); !reflect.DeepEqual(keys, []string{"step:load:0", "now:clock:0", "step:load:1"}) {
		t.Fatalf("keys = %v", keys)
	}
}

func TestNowCountsReadsInsideAStepUnderIt(t *testing.T) {
	j := newDeclaredJournal()
	run := func(ctx *Context) time.Time {
		if _, err := Step(ctx, "load", func(ctx *Context) (int, error) {
			mustNow(t, ctx)
			mustNow(t, ctx)
			return 1, nil
		}); err != nil {
			t.Fatal(err)
		}
		return mustNow(t, ctx)
	}
	clock := &testClock{}
	first := run(clock.on(nowContext(j, runTimeNS)))
	if keys := beginKeys(j); !reflect.DeepEqual(keys, []string{"step:load:0", "now:clock:0", "now:clock:1", "now:clock:0"}) {
		t.Fatalf("keys = %v", keys)
	}
	step := activationID("project-1", "run-1", "", pb.ActivationKind_ACTIVATION_KIND_STEP, "step:load:0")
	if j.begins[1].GetParentActivationId() != step || j.begins[3].GetParentActivationId() != "" {
		t.Fatalf("parents = %q, %q", j.begins[1].GetParentActivationId(), j.begins[3].GetParentActivationId())
	}

	// The finished step skips its body, and the read after it keeps its place.
	clock.steady = time.Hour
	if got := run(clock.on(nowContext(j, runTimeNS))); !got.Equal(first) {
		t.Fatalf("read %v on a replay, want %v", got, first)
	}
}

func TestNowReadsTheSameTimeWhenAStepIsRetriedInPlace(t *testing.T) {
	registry := retryRegistry(t)
	durable := func() *Context { return nowContext(newDeclaredJournal(), runTimeNS) }
	byKey := func() *Context { return keyedContext(&recordingCheckpointWriter{}) }
	for name, newRun := range map[string]func() *Context{"activations": durable, "checkpoints": byKey} {
		t.Run(name, func(t *testing.T) {
			clock := &testClock{}
			ctx := clock.on(newRun())
			ctx.shared.registry = registry
			var seen []time.Time
			if _, err := Step(ctx, "charge", func(ctx *Context) (int, error) {
				seen = append(seen, mustNow(t, ctx))
				clock.steady += time.Second
				if len(seen) < 3 {
					return 0, errors.New("declined")
				}
				return 1, nil
			}); err != nil {
				t.Fatal(err)
			}
			if len(seen) != 3 || !seen[0].Equal(seen[1]) || !seen[0].Equal(seen[2]) {
				t.Fatalf("attempts read %v", seen)
			}
		})
	}
}

func TestNowInATool(t *testing.T) {
	j := newDeclaredJournal()
	ctx := nowContext(j, runTimeNS)
	var read time.Time
	clock, err := NewTool("clock", func(ctx context.Context, _ map[string]any) (any, error) {
		read = mustNow(t, ctx.(*Context))
		return "ok", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := invokeAgentTool(ctx, clock, "tool:clock:0", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	if read.IsZero() || len(j.begins) != 2 || j.begins[1].GetStableKey() != "now:clock:0" || j.begins[1].GetParentActivationId() == "" {
		t.Fatalf("read %v, begins = %v", read, j.begins)
	}
}

func TestNowTakesOneWriteWhenTheRunTakesStepWrites(t *testing.T) {
	client := &writesEngineClient{}
	ctx := newWritesTestContext(client, "run-1", true)
	now := mustNow(t, ctx)
	writes, begins, completes := client.counts()
	if writes != 1 || begins != 0 || completes != 0 {
		t.Fatalf("calls: writes=%d begins=%d completes=%d", writes, begins, completes)
	}
	write := client.writes[0].GetRuns()[0].GetWrites()[0]
	output, err := inlineActivationBytes(write.GetCompleted().GetOutput())
	if want := `"` + strconv.FormatInt(now.UnixNano(), 10) + `"`; err != nil || string(output) != want || write.GetBegin().GetStableKey() != "now:clock:0" {
		t.Fatalf("recorded %s under %q, %v, want %s", output, write.GetBegin().GetStableKey(), err, want)
	}
}

func TestNowReturnsWhatStopsItBeingRecorded(t *testing.T) {
	var none *Context
	if _, err := none.Now(); !errors.Is(err, context.Canceled) {
		t.Fatalf("nil context: %v", err)
	}

	unavailable := nowContext(newDeclaredJournal(), runTimeNS)
	unavailable.activationWriter = nil
	if _, err := unavailable.Now(); !errors.Is(err, ErrDurabilityUnavailable) {
		t.Fatalf("no writer: %v", err)
	}

	down := errors.New("runtime unavailable")
	if _, err := keyedContext(&recordingCheckpointWriter{err: down}).Now(); !errors.Is(err, down) {
		t.Fatalf("checkpoint refused: %v", err)
	}

	for name, ctx := range map[string]*Context{
		"recorded":   nowContext(newDeclaredJournal(), runTimeNS),
		"unrecorded": newContext(context.Background(), Invocation{ID: "run-1"}, nil, ""),
	} {
		cancelled, cancel := context.WithCancel(ctx.Context)
		cancel()
		ctx.Context = cancelled
		if _, err := ctx.Now(); !errors.Is(err, context.Canceled) {
			t.Fatalf("%s, cancelled: %v", name, err)
		}
	}
}

func TestNowWithoutAWorkerIsTheMachinesTimeAndUnrecorded(t *testing.T) {
	ctx := newContext(context.Background(), Invocation{ID: "local", RunID: "local"}, nil, "")
	before := time.Now().Truncate(time.Millisecond)
	now := mustNow(t, ctx)
	if now.Before(before) || now.After(time.Now()) {
		t.Fatalf("read %v, want the machine's time", now)
	}
	if events := ctx.Events(); len(events) != 0 {
		t.Fatalf("events = %v", events)
	}
}

// keyedContext is a dispatch on a runtime without durable activations.
func keyedContext(writer stepCheckpointWriter) *Context {
	return newContext(context.Background(), Invocation{
		ID: "run-1", RunID: "run-1", ComponentName: "wf", ComponentType: ComponentTypeWorkflow,
		Metadata: map[string]string{"run_time_ns": runTimeNS},
	}, writer, "project-1")
}

// stepKeyJournal remembers finished steps by key, as that runtime does.
type stepKeyJournal struct {
	done map[string][]byte
	keys []string
}

func (j *stepKeyJournal) Checkpoint(_ context.Context, request *pb.CheckpointRequest) (*pb.CheckpointResponse, error) {
	checkpoint := request.GetCheckpoint()
	switch checkpoint.GetType() {
	case pb.CheckpointType_CHECKPOINT_TYPE_STEP_STARTED:
		if output, ok := j.done[checkpoint.GetStepKey()]; ok {
			return &pb.CheckpointResponse{Success: true, Memoized: true, CachedOutput: output}, nil
		}
	case pb.CheckpointType_CHECKPOINT_TYPE_STEP_COMPLETED:
		j.done[checkpoint.GetStepKey()] = checkpoint.GetPayload()
		j.keys = append(j.keys, checkpoint.GetStepKey())
	}
	return &pb.CheckpointResponse{Success: true}, nil
}

func (*stepKeyJournal) FindByStepKey(context.Context, *pb.FindByStepKeyRequest) (*pb.FindByStepKeyResponse, error) {
	return &pb.FindByStepKeyResponse{}, nil
}

func TestNowWithoutDurableActivations(t *testing.T) {
	j := &stepKeyJournal{done: map[string][]byte{}}
	run := func(steady time.Duration) (reads []time.Time) {
		ctx := (&testClock{steady: steady}).on(keyedContext(j))
		reads = append(reads, mustNow(t, ctx))
		if _, err := Step(ctx, "load", func(ctx *Context) (int, error) {
			mustNow(t, ctx)
			return 1, nil
		}); err != nil {
			t.Fatal(err)
		}
		return append(reads, mustNow(t, ctx))
	}
	first := run(0)
	want := []string{"now:clock:0", "11:step:load:0/now:clock:0", "step:load:0", "now:clock:1"}
	if !reflect.DeepEqual(j.keys, want) {
		t.Fatalf("keys = %v, want %v", j.keys, want)
	}
	if again := run(time.Hour); !reflect.DeepEqual(again, first) || len(j.keys) != len(want) {
		t.Fatalf("a replay read %v and recorded %v, want %v", again, j.keys, first)
	}
}

func TestNowFromManyGoroutines(t *testing.T) {
	j := newDeclaredJournal()
	ctx := nowContext(j, runTimeNS)
	var group sync.WaitGroup
	for range 32 {
		group.Add(1)
		go func() {
			defer group.Done()
			if _, err := ctx.Now(); err != nil {
				t.Error(err)
			}
		}()
	}
	group.Wait()
	if len(j.committed) != 32 {
		t.Fatalf("recorded %d reads under their own keys, want 32", len(j.committed))
	}
}
