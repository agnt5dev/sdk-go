package agnt5

import (
	"context"
	"errors"
	"fmt"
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
	"google.golang.org/protobuf/proto"
)

// workerRuntime is a runtime for a whole pull worker, with several jobs at
// once. Like the real one, it keeps one result for each run.
type workerRuntime struct {
	outageRuntime

	start time.Time
	// offers are the jobs to hand out, each from a time after the start on.
	offers []jobOffer
	// result answers one send of a run's result. Sends are numbered from 1 for
	// each run. recorded says that the runtime kept it all the same.
	result func(run string, send int) (err error, recorded bool)
	// lease answers a renewal of a run's lease. Nil renews for a minute.
	lease func(run string) (*pb.RenewJobLeaseResponse, error)
	// unacknowledged makes the runtime answer without taking the result.
	unacknowledged func(run string) bool

	state         sync.Mutex
	registrations int
	completions   map[string][]*pb.CompleteJobRequest
	sentAt        map[string][]time.Duration
	results       map[string]*pb.CompleteJobRequest
}

type jobOffer struct {
	run  string
	at   time.Duration
	work time.Duration
}

func (r *workerRuntime) RegisterWorkerSession(_ context.Context, request *pb.RegisterWorkerSessionRequest, _ ...grpc.CallOption) (*pb.RegisterWorkerSessionResponse, error) {
	r.state.Lock()
	defer r.state.Unlock()
	r.registrations++
	return &pb.RegisterWorkerSessionResponse{
		WorkerSessionId:               fmt.Sprintf("session-%d", r.registrations),
		SupportedProtocolCapabilities: []string{durableActivationV1Capability, durableSuspensionV1Capability, pullCompletionLifecycleV1Capability},
		EffectiveSlotPolicy:           &pb.WorkerSlotPolicy{MinSlots: request.GetMaxSlots(), MaxSlots: request.GetMaxSlots()},
	}, nil
}

func (r *workerRuntime) PollJob(ctx context.Context, _ *pb.PollJobRequest, _ ...grpc.CallOption) (*pb.PollJobResponse, error) {
	for waited := time.Duration(0); waited < 30*time.Second; waited += time.Second {
		r.state.Lock()
		for i, offer := range r.offers {
			if time.Since(r.start) < offer.at {
				continue
			}
			r.offers = slices.Delete(r.offers, i, i+1)
			r.state.Unlock()
			return &pb.PollJobResponse{Job: &pb.JobAssignment{
				JobId: offer.run, RunId: offer.run, LeaseId: "lease-" + offer.run,
				InputData:     fmt.Appendf(nil, `{"work":%d}`, offer.work),
				ComponentType: pb.ComponentType_COMPONENT_TYPE_WORKFLOW, ComponentName: "workflow",
				Metadata: map[string]string{activationsRecordedMetadata: activationsRecordedNone},
			}}, nil
		}
		r.state.Unlock()
		if err := sleepContext(ctx, time.Second); err != nil {
			return nil, status.FromContextError(err).Err()
		}
	}
	return &pb.PollJobResponse{}, nil
}

func (r *workerRuntime) ReportWorkerCapacity(context.Context, *pb.ReportWorkerCapacityRequest, ...grpc.CallOption) (*pb.ReportWorkerCapacityResponse, error) {
	return &pb.ReportWorkerCapacityResponse{}, nil
}

func (r *workerRuntime) RenewJobLease(_ context.Context, request *pb.RenewJobLeaseRequest, _ ...grpc.CallOption) (*pb.RenewJobLeaseResponse, error) {
	if r.lease != nil {
		if response, err := r.lease(request.GetRunId()); response != nil || err != nil {
			return response, err
		}
	}
	return &pb.RenewJobLeaseResponse{Renewed: true, LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli()}, nil
}

func (r *workerRuntime) CompleteJob(ctx context.Context, request *pb.CompleteJobRequest, _ ...grpc.CallOption) (*pb.CompleteJobResponse, error) {
	r.state.Lock()
	defer r.state.Unlock()
	run := request.GetJobId()
	r.completions[run] = append(r.completions[run], proto.Clone(request).(*pb.CompleteJobRequest))
	r.sentAt[run] = append(r.sentAt[run], time.Since(r.start))
	if r.unacknowledged != nil && r.unacknowledged(run) {
		return &pb.CompleteJobResponse{}, nil
	}
	var err error
	recorded := true
	if r.result != nil {
		if err, recorded = r.result(run, len(r.completions[run])); err == nil {
			recorded = true
		}
	}
	if recorded && r.results[run] == nil {
		r.results[run] = r.completions[run][len(r.completions[run])-1]
	}
	if err != nil {
		return nil, err
	}
	return &pb.CompleteJobResponse{Acknowledged: true}, nil
}

// requireResults checks that exactly the given runs have a result, a success,
// and that the worker kept its first session.
func (r *workerRuntime) requireResults(t *testing.T, runs ...string) {
	t.Helper()
	r.state.Lock()
	defer r.state.Unlock()
	var got []string
	for run, result := range r.results {
		if !result.GetSuccess() {
			t.Errorf("%s ended with %s", run, result.GetErrorMessage())
		}
		got = append(got, run)
	}
	slices.Sort(got)
	slices.Sort(runs)
	if !slices.Equal(got, runs) {
		t.Errorf("runs with a result = %v, want %v", got, runs)
	}
	if r.registrations != 1 {
		t.Errorf("the worker registered %d times, want it to keep its session", r.registrations)
	}
}

// requireSteadySends checks that a run's result was never longer without a send
// than the longest wait.
func (r *workerRuntime) requireSteadySends(t *testing.T, run string) {
	t.Helper()
	r.state.Lock()
	defer r.state.Unlock()
	sent := r.sentAt[run]
	if len(sent) < 2 {
		t.Fatalf("%s: sent %d times, want it again during the outage", run, len(sent))
	}
	for i := 1; i < len(sent); i++ {
		if gap := sent[i] - sent[i-1]; gap <= 0 || gap > 2*time.Second {
			t.Fatalf("%s: send %d came %v after the one before, want at most 2s and never at once", run, i+1, gap)
		}
	}
}

// runWorkerFor runs a pull worker against runtime, stops it after a time, and
// checks that it ends right then.
func runWorkerFor(t *testing.T, runtime *workerRuntime, lifetime time.Duration, handler func(*Context) error) {
	t.Helper()
	runtime.start = time.Now()
	runtime.completions, runtime.sentAt = map[string][]*pb.CompleteJobRequest{}, map[string][]time.Duration{}
	runtime.results = map[string]*pb.CompleteJobRequest{}
	writer := newEngineEventWriter(runtime)
	defer close(writer.streamOps)
	worker := NewWorker("svc", WithWorkerID("worker-1"), WithProjectID("project-1"), WithDeploymentID("deployment-1"),
		WithMaxConcurrency(5), WithReconnectBackoff(time.Second, time.Second),
		WithDurableActivationArtifact("0lJSBAIElTtKmSY0S/XeONW7020B5x6yW0xopTX5kkg="))
	worker.eventWriter, worker.checkpointWriter = writer, writer
	type input struct {
		Work time.Duration `json:"work"`
	}
	if err := RegisterWorkflow(worker, "workflow", func(ctx *Context, in input) (string, error) {
		if err := sleepContext(ctx, in.Work); err != nil {
			return "", err
		}
		if handler != nil {
			return "done", handler(ctx)
		}
		return "done", nil
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	time.AfterFunc(lifetime, cancel)
	err := worker.runWithReconnect(ctx, func(ctx context.Context) error { return worker.runPullWorker(ctx, runtime) })
	if !errors.Is(err, context.Canceled) || time.Since(runtime.start) != lifetime {
		t.Fatalf("worker = %v after %v, want it stopped after %v", err, time.Since(runtime.start), lifetime)
	}
}

// threeJobsAndALongOne are three jobs that finish at once and one that is still
// at work when they wait to report.
func threeJobsAndALongOne(work time.Duration) []jobOffer {
	return []jobOffer{{run: "run-1"}, {run: "run-2"}, {run: "run-3"}, {run: "run-long", work: work}}
}

func TestFinishedJobsKeepTheirResultsThroughAnOutage(t *testing.T) {
	for _, outage := range []time.Duration{3 * time.Second, 25 * time.Second, 280 * time.Second} {
		t.Run(outage.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runtime := &workerRuntime{offers: threeJobsAndALongOne(outage / 2)}
				runtime.result = func(string, int) (error, bool) {
					if time.Since(runtime.start) < outage {
						return errNotSent, false
					}
					return nil, false
				}
				runWorkerFor(t, runtime, outage+10*time.Second, nil)
				runtime.requireResults(t, "run-1", "run-2", "run-3", "run-long")
				for _, run := range []string{"run-1", "run-2", "run-3", "run-long"} {
					runtime.requireSteadySends(t, run)
				}
			})
		})
	}
}

// A runtime that is away altogether renews no lease either. The results wait
// for as long as the leases last, and the worker goes on after that.
func TestFinishedJobsWaitNoLongerThanTheirLeases(t *testing.T) {
	for outage, survives := range map[time.Duration]bool{25 * time.Second: true, 280 * time.Second: false} {
		t.Run(outage.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runtime := &workerRuntime{offers: []jobOffer{{run: "run-1"}, {run: "run-2"}, {run: "run-later", at: outage}}}
				away := func() error {
					if time.Since(runtime.start) < outage {
						return errNotSent
					}
					return nil
				}
				runtime.result = func(string, int) (error, bool) { return away(), false }
				runtime.lease = func(string) (*pb.RenewJobLeaseResponse, error) { return nil, away() }
				runWorkerFor(t, runtime, outage+10*time.Second, nil)
				if survives {
					runtime.requireResults(t, "run-1", "run-2", "run-later")
					return
				}
				runtime.requireResults(t, "run-later")
				if sent := runtime.sentAt["run-1"]; sent[len(sent)-1] > time.Minute {
					t.Errorf("a result was sent after %v, when its lease was over", sent[len(sent)-1])
				}
			})
		})
	}
}

func TestAResultTheRuntimeNeverTakesCostsOnlyItsOwnJob(t *testing.T) {
	tests := map[string]func(*workerRuntime){
		"never reached": func(r *workerRuntime) {
			r.result = func(run string, _ int) (error, bool) {
				if run == "run-long" || run == "run-later" {
					return nil, false
				}
				return errNotSent, false
			}
		},
		"never acknowledged": func(r *workerRuntime) {
			r.unacknowledged = func(run string) bool { return run != "run-long" && run != "run-later" }
		},
	}
	for name, away := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logged := captureActivationWritesLog(t)
				// All five slots are taken until the limit, so the last job
				// shows that a slot is free again.
				runtime := &workerRuntime{offers: append(threeJobsAndALongOne(320*time.Second),
					jobOffer{run: "run-4"}, jobOffer{run: "run-later", at: 10 * time.Second})}
				away(runtime)
				runWorkerFor(t, runtime, 340*time.Second, nil)
				runtime.requireResults(t, "run-long", "run-later")
				for _, run := range []string{"run-1", "run-2", "run-3", "run-4"} {
					sent := runtime.sentAt[run]
					if last := sent[len(sent)-1]; last > completeJobFor || last < completeJobFor-2*time.Second {
						t.Errorf("%s: last sent after %v, want it until %v", run, last, completeJobFor)
					}
					if !strings.Contains(logged(), run) {
						t.Errorf("nothing says that the result of %s was dropped:\n%s", run, logged())
					}
				}
				if first := runtime.sentAt["run-later"][0]; first < completeJobFor || first > completeJobFor+time.Second {
					t.Errorf("a waiting result freed its slot after %v, want %v", first, completeJobFor)
				}
			})
		})
	}
}

// A runtime that hangs gets each send for three seconds.
func TestAResultGoesAgainToARuntimeThatHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &outageRuntime{hang: "job"}
		start := time.Now()
		if err := runPullJob(t, t.Context(), runtime, oneStep); err != nil || time.Since(start) != completeJobFor {
			t.Fatalf("job = %v after %v, want it dropped after %v", err, time.Since(start), completeJobFor)
		}
		if sends := len(runtime.sends("job")); sends < 55 {
			t.Fatalf("sent %d times in %v", sends, completeJobFor)
		}
	})
}

// The runtime answers a repeat with what it recorded only when the two are the
// same. The session is the one thing that may differ.
func TestAResultWhoseAnswerWasLostIsRepeatedUnchanged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &workerRuntime{offers: threeJobsAndALongOne(5 * time.Second)}
		runtime.result = func(run string, send int) (error, bool) {
			if send <= 4 && run != "run-long" {
				return errAnswerLost, true
			}
			return nil, false
		}
		runWorkerFor(t, runtime, 10*time.Second, nil)
		runtime.requireResults(t, "run-1", "run-2", "run-3", "run-long")
		for _, run := range []string{"run-1", "run-2", "run-3"} {
			sent := runtime.completions[run]
			if len(sent) != 5 || len(sent[0].GetLifecycleRecords()) == 0 {
				t.Fatalf("%s: %d sends with %d events, want 5 with the run's events", run, len(sent), len(sent[0].GetLifecycleRecords()))
			}
			for _, repeat := range sent[1:] {
				if !proto.Equal(sent[0], repeat) {
					t.Fatalf("%s: a repeat differs:\n%v\n%v", run, sent[0], repeat)
				}
			}
		}
	})
}

// The runtime can know that a result was recorded without being able to read it
// yet. That decides nothing, so it doesn't count as a refusal.
func TestAResultWithAnUnknownOutcomeIsSentAgain(t *testing.T) {
	unknown := typedActivationError(t, codes.Unavailable, pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_UNKNOWN_WRITE_OUTCOME)
	for name, recorded := range map[string]bool{"recorded": true, "not recorded": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runtime := &workerRuntime{offers: threeJobsAndALongOne(5 * time.Second)}
				runtime.result = func(run string, send int) (error, bool) {
					if run == "run-1" && send <= 2*maxCompleteJobRefusals {
						return unknown, recorded
					}
					return nil, false
				}
				runWorkerFor(t, runtime, 20*time.Second, nil)
				runtime.requireResults(t, "run-1", "run-2", "run-3", "run-long")
				sent := runtime.completions["run-1"]
				if len(sent) != 2*maxCompleteJobRefusals+1 {
					t.Fatalf("sent %d times, want %d", len(sent), 2*maxCompleteJobRefusals+1)
				}
				for _, repeat := range sent[1:] {
					if !proto.Equal(sent[0], repeat) {
						t.Fatalf("a repeat differs:\n%v\n%v", sent[0], repeat)
					}
				}
			})
		})
	}
}

func TestARefusedResultCostsOnlyItsOwnJob(t *testing.T) {
	refusals := []struct {
		err   error
		sends int
	}{
		{status.Error(codes.InvalidArgument, "record over the limit"), 1},
		{status.Error(codes.AlreadyExists, "another outcome"), 1},
		{status.Error(codes.FailedPrecondition, "lease fence mismatch for run run-1: lease lease-run-1 attempt 0 was released (expired)"), 1},
		{status.Error(codes.FailedPrecondition, "completion project/run does not match materialized Run"), 1},
		{status.Error(codes.Internal, "lease fence mismatch for run run-1: lease lease-run-1 is not the current lease lease-2"), 1},
		{status.Error(codes.PermissionDenied, "not yours"), 3},
		{status.Error(codes.NotFound, "run not found"), 3},
		{status.Error(codes.Internal, "boom"), 3},
		{status.Error(codes.ResourceExhausted, "busy"), 3},
	}
	for _, refusal := range refusals {
		t.Run(status.Code(refusal.err).String()+"/"+status.Convert(refusal.err).Message(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logged := captureActivationWritesLog(t)
				runtime := &workerRuntime{offers: threeJobsAndALongOne(5 * time.Second)}
				runtime.result = func(run string, send int) (error, bool) {
					if run == "run-1" {
						return refusal.err, false
					}
					return nil, false
				}
				runWorkerFor(t, runtime, 10*time.Second, nil)
				runtime.requireResults(t, "run-2", "run-3", "run-long")
				sent := runtime.sentAt["run-1"]
				if len(sent) != refusal.sends || sent[len(sent)-1]-sent[0] > 300*time.Millisecond {
					t.Errorf("sent at %v, want %d times", sent, refusal.sends)
				}
				if !strings.Contains(logged(), "run-1") {
					t.Errorf("nothing says that the result was dropped: %s", logged())
				}
			})
		})
	}
}

// Refusals count, and an outage between them doesn't.
func TestAnOutageIsNotCountedAsARefusal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &workerRuntime{offers: []jobOffer{{run: "run-1"}}}
		runtime.result = func(_ string, send int) (error, bool) {
			switch {
			case send == 2 || send == 8:
				return status.Error(codes.Internal, "boom"), false
			case send < 12:
				return status.Error(codes.FailedPrecondition, "segment sealed"), false
			}
			return nil, false
		}
		runWorkerFor(t, runtime, 40*time.Second, nil)
		runtime.requireResults(t, "run-1")
	})
}

// A session that the runtime doesn't know yet is replaced at once the first
// time, and with pauses after that.
func TestAResultWaitsForASessionTheRuntimeTakes(t *testing.T) {
	for _, message := range []string{"worker session is not active", "worker session does not own this project/deployment lease"} {
		t.Run(message, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runtime := &workerRuntime{offers: threeJobsAndALongOne(25 * time.Second)}
				runtime.result = func(string, int) (error, bool) {
					if time.Since(runtime.start) < 20*time.Second {
						return status.Error(codes.PermissionDenied, message), false
					}
					return nil, false
				}
				runWorkerFor(t, runtime, 40*time.Second, nil)
				if len(runtime.results) != 4 {
					t.Errorf("%d results, want 4", len(runtime.results))
				}
				if runtime.registrations < 2 || runtime.registrations > 60 {
					t.Errorf("registered %d times in 20s", runtime.registrations)
				}
			})
		})
	}
}

// runWorkerFor checks that the worker ends right when it is stopped, and the
// bubble that nothing of it is left.
func TestShutdownDoesNotWaitForResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &workerRuntime{offers: threeJobsAndALongOne(time.Hour)}
		runtime.result = func(string, int) (error, bool) { return errNotSent, false }
		runWorkerFor(t, runtime, 10*time.Second, nil)
		runtime.requireResults(t)
		if sent := runtime.sentAt["run-1"]; len(sent) < 5 {
			t.Errorf("sent %d times before the shutdown", len(sent))
		}
	})
}

// A shutdown also ends a send that the runtime doesn't answer.
func TestShutdownEndsASendThatHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &outageRuntime{hang: "job"}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		time.AfterFunc(10*time.Second, cancel)
		start := time.Now()
		if err := runPullJob(t, ctx, runtime, oneStep); !errors.Is(err, context.Canceled) || time.Since(start) != 10*time.Second {
			t.Fatalf("job = %v after %v, want it stopped after 10s", err, time.Since(start))
		}
	})
}

func TestALostLeaseEndsOnlyItsOwnWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &workerRuntime{offers: threeJobsAndALongOne(50 * time.Second)}
		var lostAt time.Duration
		runtime.lease = func(run string) (*pb.RenewJobLeaseResponse, error) {
			if run != "run-1" {
				return nil, nil
			}
			lostAt = time.Since(runtime.start)
			return &pb.RenewJobLeaseResponse{Outcome: pb.LeaseRenewalOutcome_LEASE_RENEWAL_OUTCOME_AUTHORITY_LOST}, nil
		}
		runtime.result = func(string, int) (error, bool) {
			if time.Since(runtime.start) < 45*time.Second {
				return errNotSent, false
			}
			return nil, false
		}
		runWorkerFor(t, runtime, time.Minute, nil)
		runtime.requireResults(t, "run-2", "run-3", "run-long")
		sent := runtime.sentAt["run-1"]
		if last := sent[len(sent)-1]; lostAt == 0 || last > lostAt {
			t.Errorf("sent after %v, and the lease was lost after %v", last, lostAt)
		}
	})
}

// Events that don't fit into the result go ahead of it, and the result waits
// behind them.
func TestEventsAheadOfAResultSurviveAnOutage(t *testing.T) {
	for _, outage := range []time.Duration{25 * time.Second, 280 * time.Second} {
		t.Run(outage.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runtime := &workerRuntime{offers: threeJobsAndALongOne(outage + 5*time.Second)}
				runtime.awayFor("events", outage)
				runWorkerFor(t, runtime, outage+10*time.Second, func(ctx *Context) error {
					for range pullLifecycleMaxRecords {
						if err := ctx.Emit(Event{Type: "custom.note"}); err != nil {
							return err
						}
					}
					return nil
				})
				runtime.requireResults(t, "run-1", "run-2", "run-3", "run-long")
				if notes := strings.Count(runtime.recorded(), "custom.note"); notes != 4*pullLifecycleMaxRecords {
					t.Errorf("%d events recorded, want %d", notes, 4*pullLifecycleMaxRecords)
				}
			})
		})
	}
}

// A pause has no result to wait with. It is given up after 45 seconds, and the
// other jobs go on.
func TestAPauseTheRuntimeNeverTakesCostsOnlyItsOwnJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runtime := &workerRuntime{offers: threeJobsAndALongOne(60 * time.Second)}
		runtime.neverAnswers("suspend")
		runtime.result = func(string, int) (error, bool) {
			if time.Since(runtime.start) < 55*time.Second {
				return errNotSent, false
			}
			return nil, false
		}
		runWorkerFor(t, runtime, 70*time.Second, func(ctx *Context) error {
			if ctx.RunID() == "run-1" {
				return ctx.Sleep(time.Hour)
			}
			return nil
		})
		runtime.requireResults(t, "run-2", "run-3", "run-long")
	})
}

func TestIsCompletionOutage(t *testing.T) {
	for _, test := range []struct {
		err  error
		want bool
	}{
		{errNotSent, true},
		{errAnswerLost, true},
		{errors.New("not acknowledged"), true},
		{status.Error(codes.DeadlineExceeded, "context deadline exceeded"), true},
		{status.Error(codes.Canceled, "operation cancelled"), true},
		{status.Error(codes.FailedPrecondition, "segment sealed"), true},
		{typedActivationError(t, codes.Unavailable, pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_UNKNOWN_WRITE_OUTCOME), true},
		{typedActivationError(t, codes.Unavailable, pb.ActivationErrorCode_ACTIVATION_ERROR_CODE_PAYLOAD_CONFLICT), false},
		{status.Error(codes.Internal, "quorum not reached"), true},
		{status.Error(codes.Internal, "stream terminated by RST_STREAM with error code: PROTOCOL_ERROR"), true},
		{status.Error(codes.Internal, "decode Run failed"), false},
		{status.Error(codes.PermissionDenied, "no"), false},
		{status.Error(codes.FailedPrecondition, "no"), false},
	} {
		if got := isCompletionOutage(fmt.Errorf("agnt5: complete pull job run-1: %w", test.err)); got != test.want {
			t.Errorf("%v: %v, want %v", test.err, got, test.want)
		}
	}
}
