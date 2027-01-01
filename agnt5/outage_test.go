package agnt5

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// The tests below run a whole pull job in a synctest bubble: its clock moves on
// only when every goroutine waits, and a goroutine left behind fails the test.

var (
	// errNotSent is what gRPC answers when nothing listens: no connection was
	// made, so the request didn't leave.
	errNotSent = status.Error(codes.Unavailable, `connection error: desc = "transport: Error while dialing: dial tcp: connect: connection refused"`)
	// errAnswerLost is what it answers when the connection breaks under a
	// request, which may have been recorded.
	errAnswerLost = status.Error(codes.Unavailable, "error reading from server: EOF")
)

// outageRuntime is a runtime with a journal that can be away.
type outageRuntime struct {
	writesEngineClient

	mu      sync.Mutex
	journal []string
	sent    map[string][]time.Time
	// fail returns the error for one send of an operation, and whether the
	// runtime recorded it all the same. Sends are numbered from 1.
	fail func(op string, send int) (err error, recorded bool)
	// renew answers a lease renewal. Nil renews for a minute.
	renew func() (*pb.RenewJobLeaseResponse, error)
	// hang makes an operation wait for its context.
	hang string
	// claim is how long the job's lease lasts when it starts. Zero is the
	// worker's default.
	claim  time.Duration
	jobs   []*pb.CompleteJobRequest
	leases sync.Map
}

// awayFor makes the runtime unreachable for a time, from the first send of op.
func (r *outageRuntime) awayFor(op string, outage time.Duration) {
	var since time.Time
	r.fail = func(sent string, _ int) (error, bool) {
		if since.IsZero() && sent == op {
			since = time.Now()
		}
		if since.IsZero() || time.Since(since) >= outage {
			return nil, false
		}
		return errNotSent, false
	}
}

func (r *outageRuntime) call(ctx context.Context, op string, records ...string) error {
	r.mu.Lock()
	if r.sent == nil {
		r.sent = make(map[string][]time.Time)
	}
	r.sent[op] = append(r.sent[op], time.Now())
	if r.hang == op {
		r.mu.Unlock()
		<-ctx.Done()
		return status.FromContextError(ctx.Err()).Err()
	}
	defer r.mu.Unlock()
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	if r.fail != nil {
		if err, recorded := r.fail(op, len(r.sent[op])); err != nil {
			if recorded {
				r.journal = append(r.journal, records...)
			}
			return err
		}
	}
	r.journal = append(r.journal, records...)
	return nil
}

func (r *outageRuntime) AppendBatch(ctx context.Context, request *pb.AppendBatchRequest, _ ...grpc.CallOption) (*pb.AppendBatchResponse, error) {
	var types []string
	for _, record := range request.GetRecords() {
		types = append(types, record.GetEventType())
	}
	if err := r.call(ctx, "events", types...); err != nil {
		return nil, err
	}
	return &pb.AppendBatchResponse{Offsets: make([]uint64, len(types)), WrittenCount: int32(len(types))}, nil
}

func (r *outageRuntime) BeginActivation(ctx context.Context, request *pb.BeginActivationRequest, opts ...grpc.CallOption) (*pb.BeginActivationResponse, error) {
	if err := r.call(ctx, "begin", request.GetDisplayName()+" begun"); err != nil {
		return nil, err
	}
	return r.writesEngineClient.BeginActivation(ctx, request, opts...)
}

func (r *outageRuntime) CompleteActivation(ctx context.Context, request *pb.CompleteActivationRequest, opts ...grpc.CallOption) (*pb.CompleteActivationResponse, error) {
	if err := r.call(ctx, "complete", "step completed"); err != nil {
		return nil, err
	}
	return r.writesEngineClient.CompleteActivation(ctx, request, opts...)
}

func (r *outageRuntime) FailActivation(ctx context.Context, request *pb.FailActivationRequest, opts ...grpc.CallOption) (*pb.FailActivationResponse, error) {
	if err := r.call(ctx, "fail", "step failed"); err != nil {
		return nil, err
	}
	return r.writesEngineClient.FailActivation(ctx, request, opts...)
}

func (r *outageRuntime) SuspendActivation(ctx context.Context, request *pb.SuspendActivationRequest, _ ...grpc.CallOption) (*pb.SuspendActivationResponse, error) {
	if err := r.call(ctx, "suspend", "suspended"); err != nil {
		return nil, err
	}
	return &pb.SuspendActivationResponse{Accepted: true}, nil
}

func (r *outageRuntime) FindByStepKey(ctx context.Context, _ *pb.FindByStepKeyRequest, _ ...grpc.CallOption) (*pb.FindByStepKeyResponse, error) {
	if err := r.call(ctx, "find"); err != nil {
		return nil, err
	}
	return &pb.FindByStepKeyResponse{}, nil
}

func (r *outageRuntime) CompleteJob(ctx context.Context, request *pb.CompleteJobRequest, _ ...grpc.CallOption) (*pb.CompleteJobResponse, error) {
	var types []string
	for _, record := range request.GetLifecycleRecords() {
		types = append(types, record.GetEventType())
	}
	if err := r.call(ctx, "job", append(types, request.GetMetadata()["completion_event_type"])...); err != nil {
		return nil, err
	}
	r.jobs = append(r.jobs, request)
	return &pb.CompleteJobResponse{Acknowledged: true}, nil
}

func (r *outageRuntime) RenewJobLease(context.Context, *pb.RenewJobLeaseRequest, ...grpc.CallOption) (*pb.RenewJobLeaseResponse, error) {
	if r.renew != nil {
		return r.renew()
	}
	return &pb.RenewJobLeaseResponse{Renewed: true, LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli()}, nil
}

func (r *outageRuntime) sends(op string) []time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.sent[op])
}

func (r *outageRuntime) recorded() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.journal, ", ")
}

const (
	runBegins = "run.started, workflow.started"
	runEnds   = "workflow.completed, run.completed"
)

// runPullJob runs handler as a pull job against runtime, and returns what the
// worker's slot gets. capabilities are added to durable steps.
func runPullJob(t *testing.T, ctx context.Context, runtime *outageRuntime, handler func(*Context) (string, error), capabilities ...string) error {
	t.Helper()
	writer := newEngineEventWriter(runtime)
	defer close(writer.streamOps)
	worker := NewWorker("svc", WithWorkerID("worker-1"), WithProjectID("project-1"),
		WithDurableActivationArtifact("0lJSBAIElTtKmSY0S/XeONW7020B5x6yW0xopTX5kkg="))
	worker.eventWriter, worker.checkpointWriter = writer, writer
	offered := append([]string{durableActivationV1Capability, durableSuspensionV1Capability, pullCompletionLifecycleV1Capability}, capabilities...)
	if err := worker.applyProtocolNegotiation(offered, nil); err != nil {
		t.Fatal(err)
	}
	if err := RegisterWorkflow(worker, "workflow", func(ctx *Context, _ map[string]any) (string, error) {
		return handler(ctx)
	}); err != nil {
		t.Fatal(err)
	}
	claim := cmp.Or(runtime.claim.Milliseconds(), defaultClaimTimeoutMS)
	return worker.executePolledJob(ctx, runtime, newPullSession("session-1", nil), "session-1", claim, &pb.JobAssignment{
		JobId: "run-1", RunId: "run-1", LeaseId: "lease-1", InputData: []byte(`{}`),
		ComponentType: pb.ComponentType_COMPONENT_TYPE_WORKFLOW, ComponentName: "workflow",
		Metadata: map[string]string{activationsRecordedMetadata: activationsRecordedNone},
	}, &runtime.leases)
}

// requireCloseSends fails when two sends of an operation are further apart than
// the longest wait, or when it wasn't sent again at all.
func requireCloseSends(t *testing.T, sends []time.Time) {
	t.Helper()
	if len(sends) < 2 {
		t.Fatalf("sent %d times, want it again during the outage", len(sends))
	}
	for i := 1; i < len(sends); i++ {
		if gap := sends[i].Sub(sends[i-1]); gap > 2250*time.Millisecond {
			t.Fatalf("send %d came %v after the one before, want at most 2.25s", i+1, gap)
		}
	}
}

func oneStep(ctx *Context) (string, error) {
	return Step(ctx, "load", func(*Context) (string, error) { return "loaded", nil })
}

func TestClassicCallsSurviveAnOutage(t *testing.T) {
	boom := errors.New("boom")
	caught := func(ctx *Context) (string, error) {
		if _, err := Step(ctx, "load", func(*Context) (string, error) { return "", boom }); err != boom {
			return "", fmt.Errorf("step error = %w, want its own", err)
		}
		return "caught", nil
	}
	tests := []struct {
		op      string
		handler func(*Context) (string, error)
		want    string
	}{
		{"events", oneStep, runBegins + ", load begun, step completed, " + runEnds},
		{"begin", oneStep, runBegins + ", load begun, step completed, " + runEnds},
		{"complete", oneStep, runBegins + ", load begun, step completed, " + runEnds},
		{"fail", caught, runBegins + ", load begun, step failed, " + runEnds},
		{"suspend", func(ctx *Context) (string, error) { return "", ctx.Sleep(time.Hour) }, runBegins + ", sleep:0 begun, suspended"},
	}
	for _, outage := range []time.Duration{3 * time.Second, 25 * time.Second, 45 * time.Second} {
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s/%v", test.op, outage), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					runtime := &outageRuntime{}
					runtime.awayFor(test.op, outage)
					if err := runPullJob(t, t.Context(), runtime, test.handler); err != nil {
						t.Fatalf("job: %v", err)
					}
					if got := runtime.recorded(); got != test.want {
						t.Fatalf("journal = %s\nwant      %s", got, test.want)
					}
					requireCloseSends(t, runtime.sends(test.op))
				})
			})
		}
	}
}

// The events that wait to go ahead of a pause go through an outage too.
func TestEventsBeforeAPauseSurviveAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &outageRuntime{}
		runtime.fail = func(op string, send int) (error, bool) {
			// The second time is right before the pause.
			if op == "events" && send > 1 && send < 10 {
				return errNotSent, false
			}
			return nil, false
		}
		err := runPullJob(t, t.Context(), runtime, func(ctx *Context) (string, error) {
			err := ctx.Sleep(time.Hour)
			_ = ctx.Emit(Event{Type: "custom.note"})
			return "", err
		})
		if want := runBegins + ", sleep:0 begun, custom.note, suspended"; err != nil || runtime.recorded() != want {
			t.Fatalf("job = %v, journal = %s\nwant %s", err, runtime.recorded(), want)
		}
	})
}

func TestStepLookupSurvivesAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &outageRuntime{}
		runtime.awayFor("find", 45*time.Second)
		writer := newEngineEventWriter(runtime)
		defer close(writer.streamOps)
		if _, err := findByStepKey(newWritesTestContextOn(writer, "run-1", false), "step:load:0"); err != nil {
			t.Fatal(err)
		}
		requireCloseSends(t, runtime.sends("find"))
	})
}

// A repeat of a call whose first answer was lost carries the same request, so
// the runtime can answer it with what it recorded.
func TestClassicCallIsRepeatedUnchanged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &outageRuntime{}
		runtime.fail = func(op string, send int) (error, bool) {
			if send == 1 && (op == "begin" || op == "complete") {
				return errAnswerLost, true
			}
			return nil, false
		}
		ran := 0
		err := runPullJob(t, t.Context(), runtime, func(ctx *Context) (string, error) {
			return Step(ctx, "load", func(*Context) (string, error) { ran++; return "loaded", nil })
		})
		if err != nil || ran != 1 || len(runtime.sends("begin")) != 2 || len(runtime.sends("complete")) != 2 {
			t.Fatalf("job = %v after %d runs of the body, sends %v", err, ran, runtime.sent)
		}
	})
}

// A longer outage fails the run as before, once the time is over.
func TestClassicCallGivesUpInsideTheLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &outageRuntime{}
		runtime.fail = func(op string, _ int) (error, bool) {
			if op == "begin" {
				return errNotSent, false
			}
			return nil, false
		}
		start := time.Now()
		var stepErr error
		err := runPullJob(t, t.Context(), runtime, func(ctx *Context) (string, error) {
			_, stepErr = oneStep(ctx)
			return "", stepErr
		})
		if took := time.Since(start); err != nil || took != activationRetryFor {
			t.Fatalf("job = %v after %v, want the run's failure after %v", err, took, activationRetryFor)
		}
		if !errors.Is(stepErr, ErrActivationUnknownOutcome) {
			t.Fatalf("step error = %v", stepErr)
		}
		if want := runBegins + ", workflow.failed, run.failed"; runtime.recorded() != want {
			t.Fatalf("journal = %s\nwant      %s", runtime.recorded(), want)
		}
	})
}

// A lease that can't be renewed can run out before the time for a call does.
// The call ends with it, and nothing is reported: the run is handed out again.
func TestClassicCallEndsWithALeaseThatCannotBeRenewed(t *testing.T) {
	tests := map[string]struct {
		claim, work time.Duration
	}{
		"a short lease":                     {claim: 20 * time.Second},
		"the default lease, mostly used up": {claim: time.Minute, work: 25 * time.Second},
	}
	for name, test := range tests {
		for _, op := range []string{"events", "begin", "complete", "suspend"} {
			for _, hangs := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/hangs=%v", name, op, hangs), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						runtime := &outageRuntime{claim: test.claim}
						if hangs {
							runtime.hang = op
						} else {
							runtime.neverAnswers(op)
						}
						runtime.renew = func() (*pb.RenewJobLeaseResponse, error) { return nil, errNotSent }
						start := time.Now()
						err := runPullJob(t, t.Context(), runtime, func(ctx *Context) (string, error) {
							time.Sleep(test.work)
							if op == "suspend" {
								return "", ctx.Sleep(time.Hour)
							}
							return oneStep(ctx)
						})
						if took := time.Since(start); err != nil || took != test.claim {
							t.Fatalf("job = %v after %v, want it to end with its lease after %v", err, took, test.claim)
						}
						if len(runtime.sends("job")) != 0 || strings.Contains(runtime.recorded(), "failed") {
							t.Fatalf("an outcome was reported after the lease: %s", runtime.recorded())
						}
					})
				})
			}
		}
	}
}

// stepCallHandlers has, for each classic call, a handler that makes it.
var stepCallHandlers = map[string]func(*Context) (string, error){
	"begin":    oneStep,
	"complete": oneStep,
	"fail": func(ctx *Context) (string, error) {
		boom := errors.New("boom")
		if _, err := Step(ctx, "load", func(*Context) (string, error) { return "", boom }); err != boom {
			return "", fmt.Errorf("step error = %w, want its own", err)
		}
		return "caught", nil
	},
	"suspend": func(ctx *Context) (string, error) { return "", ctx.Sleep(time.Hour) },
}

// requireStepCallGoesAgain refuses the first 5 sends of op with refusal, and
// requires that the 6th one settles it.
func requireStepCallGoesAgain(t *testing.T, op string, handler func(*Context) (string, error), refusal error, capabilities ...string) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		runtime := &outageRuntime{}
		runtime.fail = func(sent string, send int) (error, bool) {
			if sent == op && send <= 5 {
				return refusal, false
			}
			return nil, false
		}
		if err := runPullJob(t, t.Context(), runtime, handler, capabilities...); err != nil || strings.Contains(runtime.recorded(), "run.failed") {
			t.Fatalf("job = %v, journal = %s", err, runtime.recorded())
		}
		if sends := len(runtime.sends(op)); sends != 6 {
			t.Fatalf("sent %d times, want 6", sends)
		}
	})
}

// Right after a partition's leader changed, the new one can know that a call was
// recorded without being able to read the record yet. It decided nothing, so the
// call goes again. Any other typed answer is final.
func TestClassicCallGoesAgainWhenTheRuntimeCannotTellItsOutcome(t *testing.T) {
	unknown := typedActivationError(t, codes.Unavailable, pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_UNKNOWN_WRITE_OUTCOME)
	for op, handler := range stepCallHandlers {
		t.Run(op, func(t *testing.T) { requireStepCallGoesAgain(t, op, handler, unknown) })
	}
	t.Run("write", func(t *testing.T) {
		requireStepCallGoesAgain(t, "write", oneStep, unknown, activationWritesV1Capability)
	})
	synctest.Test(t, func(t *testing.T) {
		conflict := typedActivationError(t, codes.Unavailable, pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_PAYLOAD_CONFLICT)
		runtime := &outageRuntime{}
		runtime.fail = func(op string, _ int) (error, bool) {
			if op == "complete" {
				return conflict, false
			}
			return nil, false
		}
		_ = runPullJob(t, t.Context(), runtime, oneStep)
		if sends := len(runtime.sends("complete")); sends != 1 {
			t.Fatalf("a decided answer was asked for %d times", sends)
		}
	})
}

// While a partition changes leader its journal is sealed, and the runtime says
// so with the code it uses for decisions.
func TestClassicCallGoesAgainWhenTheSegmentIsSealed(t *testing.T) {
	for op, handler := range stepCallHandlers {
		t.Run(op, func(t *testing.T) {
			requireStepCallGoesAgain(t, op, handler, status.Error(codes.FailedPrecondition, "segment sealed"))
		})
	}
}

const leaseRecordSettling = "storage error: lease authority has an uncommitted journal transition"

// Just after a partition changed leader, the run's latest lease renewal can
// still wait for its replicas when a result arrives. The runtime says so with
// the code it uses for its own faults.
func TestStepCallGoesAgainWhileTheLeaseRecordSettles(t *testing.T) {
	settling := status.Error(codes.Internal, leaseRecordSettling)
	for _, op := range []string{"complete", "fail"} {
		t.Run(op, func(t *testing.T) { requireStepCallGoesAgain(t, op, stepCallHandlers[op], settling) })
	}
	t.Run("write", func(t *testing.T) {
		requireStepCallGoesAgain(t, "write", oneStep, settling, activationWritesV1Capability)
	})
}

// Events may not come twice, so the answer isn't on the list they share.
func TestOtherInternalErrorsOfAStepCallAreFinal(t *testing.T) {
	typed, err := status.New(codes.Internal, leaseRecordSettling).WithDetails(&pb.ActivationErrorDetail{Code: pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_STALE_AUTHORITY})
	if err != nil {
		t.Fatal(err)
	}
	if isRetryableActivationRPCError(status.Error(codes.Internal, leaseRecordSettling)) {
		t.Error("events would be sent again on it")
	}
	for name, refusal := range map[string]error{
		"typed":       typed.Err(),
		"no message":  status.Error(codes.Internal, ""),
		"other fault": status.Error(codes.Internal, "storage error: disk full"),
		"and more":    status.Error(codes.Internal, leaseRecordSettling+" at offset 7"),
		"no prefix":   status.Error(codes.Internal, strings.TrimPrefix(leaseRecordSettling, "storage error: ")),
		"other case":  status.Error(codes.Internal, strings.ToUpper(leaseRecordSettling)),
		"other code":  status.Error(codes.DataLoss, leaseRecordSettling),
	} {
		for _, op := range []string{"complete", "fail", "write"} {
			t.Run(name+"/"+op, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					runtime := &outageRuntime{}
					runtime.fail = func(sent string, _ int) (error, bool) {
						if sent == op {
							return refusal, false
						}
						return nil, false
					}
					handler, capabilities := stepCallHandlers[op], []string(nil)
					if op == "write" {
						handler, capabilities = oneStep, []string{activationWritesV1Capability}
					}
					_ = runPullJob(t, t.Context(), runtime, handler, capabilities...)
					if sends := len(runtime.sends(op)); sends != 1 {
						t.Fatalf("%d sends, want one", sends)
					}
				})
			})
		}
	}
}

// Every FAILED_PRECONDITION but a sealed segment is a decision.
func TestOtherFailedPreconditionsOfAClassicCallAreFinal(t *testing.T) {
	refusals := map[string]error{
		"no message":          status.Error(codes.FailedPrecondition, ""),
		"lease":               status.Error(codes.FailedPrecondition, "lease fence mismatch for run run-1: lease lease-run-1 attempt 0 was released (expired)"),
		"state":               status.Error(codes.FailedPrecondition, "entity-state write fence does not match the active job lease"),
		"cost cap":            status.Error(codes.FailedPrecondition, "run run-1 cost cap 10 micro-dollars: 9 spent, call reserves 2"),
		"trimmed":             status.Error(codes.FailedPrecondition, "offset 1 is below retained floor 5; restart through committed cold history"),
		"gap":                 status.Error(codes.FailedPrecondition, "journal gap at offset 4; next stored offset is None"),
		"storage version":     status.Error(codes.FailedPrecondition, "unsupported journal storage version 9; readable range is 1..=3, writer version is 3"),
		"sealed and more":     status.Error(codes.FailedPrecondition, "segment sealed by an operator"),
		"more and sealed":     status.Error(codes.FailedPrecondition, "run component: segment sealed"),
		"sealed, other case":  status.Error(codes.FailedPrecondition, "Segment sealed"),
		"sealed, other code":  status.Error(codes.InvalidArgument, "segment sealed"),
		"sealed, not a reply": errors.New("segment sealed"),
	}
	for value, name := range pb.ActivationErrorCode_name {
		// The typed answer decides, whatever the message says.
		typed, err := status.New(codes.FailedPrecondition, "segment sealed").WithDetails(&pb.ActivationErrorDetail{Code: pb.ActivationErrorCode(value)})
		if err != nil {
			t.Fatal(err)
		}
		refusals[name] = typed.Err()
	}
	for name, refusal := range refusals {
		for op, handler := range stepCallHandlers {
			t.Run(name+"/"+op, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					runtime := &outageRuntime{}
					runtime.fail = func(sent string, _ int) (error, bool) {
						if sent == op {
							return refusal, false
						}
						return nil, false
					}
					start := time.Now()
					_ = runPullJob(t, t.Context(), runtime, handler)
					if sends := len(runtime.sends(op)); sends != 1 || time.Since(start) != 0 {
						t.Fatalf("%d sends in %v, want one", sends, time.Since(start))
					}
				})
			})
		}
	}
}

// An earlier try inside the runtime may have recorded the events before the
// segment was sealed, and a second copy would stay.
func TestEventsAheadOfAClassicCallDoNotGoAgainWhenTheSegmentIsSealed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &outageRuntime{}
		runtime.fail = func(sent string, _ int) (error, bool) {
			if sent == "events" {
				return status.Error(codes.FailedPrecondition, "segment sealed"), false
			}
			return nil, false
		}
		_ = runPullJob(t, t.Context(), runtime, oneStep)
		if sends := len(runtime.sends("events")); sends != 1 {
			t.Fatalf("the events were sent %d times, want once", sends)
		}
	})
}

// A node that hangs for longer than the time still gets the sends it got before.
func TestClassicCallGoesAgainToANodeThatHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sends := 0
		_, err := callThroughOutage(t.Context(), func(context.Context) (bool, error) {
			sends++
			time.Sleep(10 * time.Second)
			return false, errHungNode
		})
		if err == nil || sends != minActivationSends {
			t.Fatalf("err = %v after %d sends, want %d", err, sends, minActivationSends)
		}
	})
}

func TestPermanentRefusalOfAClassicCallFailsAtOnce(t *testing.T) {
	for _, op := range []string{"events", "begin", "complete", "suspend"} {
		t.Run(op, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runtime := &outageRuntime{}
				runtime.fail = func(sent string, _ int) (error, bool) {
					if sent == op {
						return status.Error(codes.InvalidArgument, "no"), false
					}
					return nil, false
				}
				handler := oneStep
				if op == "suspend" {
					handler = func(ctx *Context) (string, error) { return "", ctx.Sleep(time.Hour) }
				}
				start := time.Now()
				_ = runPullJob(t, t.Context(), runtime, handler)
				if sends := len(runtime.sends(op)); sends != 1 || time.Since(start) != 0 {
					t.Fatalf("%d sends in %v, want one", sends, time.Since(start))
				}
			})
		})
	}
}

// stopsDuringTheWait runs a job whose op is never answered, and stops it 10
// seconds in. It returns the journal at the end.
func stopsDuringTheWait(t *testing.T, how, op string, capabilities ...string) string {
	t.Helper()
	runtime := &outageRuntime{}
	runtime.fail = func(sent string, _ int) (error, bool) {
		if sent == op {
			return errNotSent, false
		}
		return nil, false
	}
	start := time.Now()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stop := 10 * time.Second
	switch how {
	case "shutdown":
		time.AfterFunc(stop, cancel)
	case "cancel":
		time.AfterFunc(stop, func() {
			runtime.leases.Range(func(_, revoke any) bool { revoke.(func())(); return true })
		})
	case "lost lease":
		runtime.renew = func() (*pb.RenewJobLeaseResponse, error) {
			stop = time.Since(start)
			return &pb.RenewJobLeaseResponse{Outcome: pb.LeaseRenewalOutcome_LEASE_RENEWAL_OUTCOME_AUTHORITY_LOST}, nil
		}
	}
	handler := func(ctx *Context) (string, error) {
		// The lease is renewed after about 30 seconds.
		if how == "lost lease" {
			time.Sleep(20 * time.Second)
		}
		_, _ = oneStep(ctx)
		return "", errors.New("the handler's own error")
	}
	_ = runPullJob(t, ctx, runtime, handler, capabilities...)
	if took := time.Since(start); took != stop {
		t.Fatalf("the job ended after %v, want right when it was stopped, after %v", took, stop)
	}
	if len(runtime.jobs) != 0 {
		t.Fatalf("the job was completed: %v", runtime.jobs)
	}
	return runtime.recorded()
}

func TestClassicCallStopsWithItsAttempt(t *testing.T) {
	for _, how := range []string{"lost lease", "cancel", "shutdown"} {
		for _, op := range []string{"events", "begin", "complete", "job"} {
			t.Run(how+"/"+op, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					if journal := stopsDuringTheWait(t, how, op); strings.Contains(journal, "failed") {
						t.Fatalf("a failure was recorded after the attempt ended: %s", journal)
					}
				})
			})
		}
	}
}

// An event that may have been recorded doesn't go again: the runtime would
// record it twice.
func TestEventsBeforeAClassicCallAreNotRepeatedWhenTheirAnswerWasLost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &outageRuntime{}
		runtime.fail = func(op string, send int) (error, bool) {
			if op == "events" && send == 1 {
				return errAnswerLost, true
			}
			return nil, false
		}
		if err := runPullJob(t, t.Context(), runtime, oneStep); err != nil {
			t.Fatal(err)
		}
		if want := runBegins + ", workflow.failed, run.failed"; runtime.recorded() != want {
			t.Fatalf("journal = %s\nwant      %s", runtime.recorded(), want)
		}
	})
}

// Batches that were recorded don't go again with one that wasn't, and what
// waits keeps its order when a flush gives up.
func TestFlushKeepsWhatWasNotRecorded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &outageRuntime{}
		runtime.fail = func(op string, send int) (error, bool) {
			if send >= 2 && time.Since(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)) < activationRetryFor+5*time.Second {
				return errNotSent, false
			}
			return nil, false
		}
		writer := newEngineEventWriter(runtime)
		defer close(writer.streamOps)
		worker := NewWorker("svc", WithProjectID("project-1"))
		worker.eventWriter, worker.journalBatchSize = writer, 2
		worker.beginLifecycleFold("run-1")
		push := func(types ...string) {
			for _, eventType := range types {
				_ = worker.writeEvent(t.Context(), journalEvent{RunID: "run-1", EventType: eventType, Metadata: map[string]string{"project_id": "project-1"}})
			}
		}
		push("a", "b", "c", "d", "e")
		fold := worker.lifecycleFoldFor("run-1")
		if err := fold.flush(withActivationRetry(t.Context()), worker, sendEventsThroughOutage); err == nil {
			t.Fatal("the flush must give up")
		}
		push("f")
		time.Sleep(10 * time.Second)
		if err := worker.flushLifecycleFold(t.Context(), "run-1"); err != nil {
			t.Fatal(err)
		}
		if got := runtime.recorded(); got != "a, b, c, d, e, f" {
			t.Fatalf("journal = %s", got)
		}
	})
}

func TestNeverReachedJournal(t *testing.T) {
	for message, want := range map[string]bool{
		`connection error: desc = "transport: Error while dialing: dial tcp 10.0.0.1:1: connect: connection refused"`: true,
		"no healthy upstream": true,
		"upstream connect error or disconnect/reset before headers. reset reason: remote connection failure":                        true,
		"upstream connect error or disconnect/reset before headers. reset reason: connection termination":                           false,
		"upstream connect error or disconnect/reset before headers. retried and the latest reset reason: remote connection failure": false,
		"error reading from server: EOF": false,
		`closing transport due to: connection error: desc = "error reading from server: EOF", received prior goaway: code: NO_ERROR`: false,
		"storage error: write quorum unavailable before local append":                                                                true,
		"quorum not reached": false,
	} {
		err := fmt.Errorf("agnt5: append 2 journal events: %w", status.Error(codes.Unavailable, message))
		if got := neverReachedJournal(err); got != want {
			t.Errorf("%s: %v, want %v", message, got, want)
		}
		if !isRetryableActivationRPCError(err) {
			t.Errorf("%s: a call that is safe to repeat must go again", message)
		}
	}
	if neverReachedJournal(status.Error(codes.DeadlineExceeded, "error while dialing")) || neverReachedJournal(errors.New("no healthy upstream")) {
		t.Error("only an unavailable runtime proves it")
	}
}

// The messages gRPC really gives: nothing listens, and a connection that breaks
// after the request arrived.
func TestNeverReachedJournalOnARealConnection(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pb.RegisterEngineServiceServer(server, &breakingEngine{stop: server.Stop})
	go func() { _ = server.Serve(listener) }()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := pb.NewEngineServiceClient(conn)
	if _, err := client.AppendBatch(t.Context(), &pb.AppendBatchRequest{}); err == nil || neverReachedJournal(err) || !isRetryableActivationRPCError(err) {
		t.Fatalf("a request that arrived: %v", err)
	}
	if _, err := client.AppendBatch(t.Context(), &pb.AppendBatchRequest{}); !neverReachedJournal(err) || !isRetryableActivationRPCError(err) {
		t.Fatalf("nothing listens: %v", err)
	}
}

// breakingEngine drops the connection of a request it got.
type breakingEngine struct {
	pb.UnimplementedEngineServiceServer
	stop func()
}

func (e *breakingEngine) AppendBatch(ctx context.Context, _ *pb.AppendBatchRequest) (*pb.AppendBatchResponse, error) {
	go e.stop()
	<-ctx.Done()
	return nil, ctx.Err()
}
