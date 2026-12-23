package agnt5

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// expiringSessionEngine refuses every call under a session but the newest one
// once the test expires it, as the runtime does when a session's token ends.
type expiringSessionEngine struct {
	testEngine

	mu        sync.Mutex
	sessions  []string
	live      string
	jobs      []*pb.JobAssignment
	renewals  []string
	completed chan *pb.CompleteJobRequest
}

func (s *expiringSessionEngine) check(session string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if session != s.live {
		return status.Error(codes.PermissionDenied, "worker session is not active")
	}
	return nil
}

func (s *expiringSessionEngine) expireSession() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.live = ""
}

func (s *expiringSessionEngine) registrations() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sessions)
}

func (s *expiringSessionEngine) RegisterWorkerSession(_ context.Context, req *pb.RegisterWorkerSessionRequest) (*pb.RegisterWorkerSessionResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.live = "session-" + string(rune('1'+len(s.sessions)))
	s.sessions = append(s.sessions, s.live)
	return &pb.RegisterWorkerSessionResponse{
		WorkerSessionId:     s.live,
		EffectiveSlotPolicy: &pb.WorkerSlotPolicy{MinSlots: 2, MaxSlots: req.GetMaxSlots(), RampThrottleMs: 1},
	}, nil
}

func (s *expiringSessionEngine) PollJob(ctx context.Context, req *pb.PollJobRequest) (*pb.PollJobResponse, error) {
	if err := s.check(req.GetWorkerSessionId()); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if len(s.jobs) > 0 {
		job := s.jobs[0]
		s.jobs = s.jobs[1:]
		s.mu.Unlock()
		return &pb.PollJobResponse{Job: job}, nil
	}
	s.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(20 * time.Millisecond):
		return &pb.PollJobResponse{}, nil
	}
}

func (s *expiringSessionEngine) RenewJobLease(_ context.Context, req *pb.RenewJobLeaseRequest) (*pb.RenewJobLeaseResponse, error) {
	if s.check(req.GetWorkerSessionId()) != nil {
		return &pb.RenewJobLeaseResponse{Outcome: pb.LeaseRenewalOutcome_LEASE_RENEWAL_OUTCOME_SESSION_INACTIVE}, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.renewals = append(s.renewals, req.GetWorkerSessionId())
	return &pb.RenewJobLeaseResponse{
		Renewed:          true,
		LeaseExpiresAtMs: time.Now().Add(time.Duration(req.GetLeaseTimeoutMs()) * time.Millisecond).UnixMilli(),
	}, nil
}

func (s *expiringSessionEngine) CompleteJob(_ context.Context, req *pb.CompleteJobRequest) (*pb.CompleteJobResponse, error) {
	if err := s.check(req.GetWorkerSessionId()); err != nil {
		return nil, err
	}
	s.completed <- req
	return &pb.CompleteJobResponse{Acknowledged: true}, nil
}

func (s *expiringSessionEngine) ReportWorkerCapacity(_ context.Context, req *pb.ReportWorkerCapacityRequest) (*pb.ReportWorkerCapacityResponse, error) {
	if err := s.check(req.GetWorkerSessionId()); err != nil {
		return nil, err
	}
	return &pb.ReportWorkerCapacityResponse{}, nil
}

func TestWorkerRunPullFinishesItsJobsWhenTheSessionExpires(t *testing.T) {
	for _, test := range []struct {
		name           string
		jobs           int
		maxConcurrency uint32
		claimTimeoutMS string
	}{
		// A free slot keeps polling, so a refused poll notices the expiry.
		{name: "a slot is polling", jobs: 1, maxConcurrency: 2, claimTimeoutMS: "60000"},
		// Every slot is busy, so only a refused renewal can notice it.
		{name: "every slot is busy", jobs: 2, maxConcurrency: 2, claimTimeoutMS: "900"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv(envClaimTimeoutMS, test.claimTimeoutMS)
			server := &expiringSessionEngine{completed: make(chan *pb.CompleteJobRequest, test.jobs)}
			for i := range test.jobs {
				id := "run-" + string(rune('a'+i))
				server.jobs = append(server.jobs, &pb.JobAssignment{
					JobId: id, RunId: id, LeaseId: "lease-" + id,
					ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
					ComponentName: "wait", InputData: []byte(`{}`),
				})
			}
			listener := newTestEngineListener(t, server)
			worker := NewWorker("svc",
				WithWorkerID("worker-pull"), WithProjectID("proj-1"), WithDeploymentID("dep-1"),
				WithWorkerMode(WorkerModePull), WithCoordinatorEndpoint("http://bufnet"),
				WithMaxConcurrency(test.maxConcurrency), WithReconnectBackoff(0, 0),
				withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
			)
			started := make(chan struct{}, 2*test.jobs)
			finish := make(chan struct{})
			if err := RegisterFunction(worker, "wait", func(ctx *Context, _ map[string]string) (map[string]string, error) {
				started <- struct{}{}
				select {
				case <-finish:
					return map[string]string{"finished": "true"}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- worker.Run(ctx) }()
			for range test.jobs {
				select {
				case <-started:
				case completion := <-server.completed:
					t.Fatalf("a job completed before the session expired: %v", completion)
				case <-time.After(10 * time.Second):
					t.Fatalf("a job never started; registrations = %d", server.registrations())
				}
			}
			server.expireSession()
			deadline := time.Now().Add(10 * time.Second)
			for server.registrations() < 2 {
				if time.Now().After(deadline) {
					t.Fatal("the worker never registered a new session")
				}
				time.Sleep(5 * time.Millisecond)
			}
			close(finish)
			for range test.jobs {
				select {
				case completion := <-server.completed:
					if !completion.GetSuccess() || completion.GetWorkerSessionId() == "session-1" {
						t.Fatalf("completion = %v, want the job's own result under the new session", completion)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("a job that was running when the session expired never completed")
				}
			}
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("worker run: %v", err)
			}
			if got := server.registrations(); got != 2 {
				t.Fatalf("registrations = %d, want one new session for the whole worker", got)
			}
		})
	}
}

func TestLeaseRenewalStopsAJobWhoseSessionCannotBeReplaced(t *testing.T) {
	client := newTestEngineClient(t, &expiringSessionEngine{live: "someone-else"})
	lost := make(chan pb.LeaseRenewalOutcome, 1)
	started := time.Now()
	stop := startExecutionLeaseRenewal(context.Background(), client, executionLeaseAuthority{
		pullSession: newPullSession("session-1", nil), runID: "run", leaseID: "lease",
		mode: pb.WorkerMode_WORKER_MODE_PULL, leaseTimeout: 200 * time.Millisecond,
	}, func(outcome pb.LeaseRenewalOutcome) { lost <- outcome })
	defer stop()
	select {
	case <-lost:
		if held := time.Since(started); held < 190*time.Millisecond {
			t.Fatalf("gave the lease up after %s, before it ran out", held)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the job kept running past the end of its lease")
	}
}

func TestLeaseRenewalPausesWhenANewSessionIsRefusedToo(t *testing.T) {
	client := newTestEngineClient(t, &expiringSessionEngine{live: "someone-else"})
	var mu sync.Mutex
	registrations := 0
	session := newPullSession("session-0", func(context.Context) (*pb.RegisterWorkerSessionResponse, error) {
		mu.Lock()
		defer mu.Unlock()
		registrations++
		return &pb.RegisterWorkerSessionResponse{WorkerSessionId: "refused-" + time.Now().String()}, nil
	})
	lost := make(chan struct{})
	stop := startExecutionLeaseRenewal(context.Background(), client, executionLeaseAuthority{
		pullSession: session, runID: "run", leaseID: "lease",
		mode: pb.WorkerMode_WORKER_MODE_PULL, leaseTimeout: 500 * time.Millisecond,
	}, func(pb.LeaseRenewalOutcome) { close(lost) })
	defer stop()
	<-lost
	mu.Lock()
	defer mu.Unlock()
	if registrations == 0 || registrations > 12 {
		t.Fatalf("registrations = %d in one lease, want about one per tenth of it", registrations)
	}
}

func TestRunScopedStateWritesNameTheSessionTheWorkerHoldsNow(t *testing.T) {
	invocation := Invocation{ID: "run", RunID: "run", LeaseID: "lease", Metadata: map[string]string{
		"worker_id": "worker", "worker_session_id": "session-1",
	}}
	session := newPullSession("session-2", nil)
	ctx := newContext(withPullSession(context.Background(), session), invocation, nil, "proj-1")
	authority, err := stateWriteAuthorityFromContext(ctx, StateScopeRun, "run")
	if err != nil {
		t.Fatal(err)
	}
	if authority.workerSessionID != "session-2" || authority.leaseID != "lease" {
		t.Fatalf("authority = %+v, want the current session under the job's lease", authority)
	}
	if got := ctx.Metadata("worker_session_id"); got != "session-1" {
		t.Fatalf("job metadata session = %q, want the session the job was granted to", got)
	}
}

// Registering a new session can stall for longer than the lease has left, in
// the job's own refresh or in another one it is waiting for.
func TestLeaseRenewalStopsAJobWhoseSessionRefreshStalls(t *testing.T) {
	stalled := func(ctx context.Context) (*pb.RegisterWorkerSessionResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	for _, waitingForAnother := range []bool{false, true} {
		t.Run(fmt.Sprintf("waiting for another=%t", waitingForAnother), func(t *testing.T) {
			client := newTestEngineClient(t, &expiringSessionEngine{live: "someone-else"})
			session := newPullSession("session-1", stalled)
			if waitingForAnother {
				session.refreshing <- struct{}{}
			}
			lost := make(chan struct{})
			stop := startExecutionLeaseRenewal(context.Background(), client, executionLeaseAuthority{
				pullSession: session, runID: "run", leaseID: "lease",
				mode: pb.WorkerMode_WORKER_MODE_PULL, leaseTimeout: 300 * time.Millisecond,
			}, func(pb.LeaseRenewalOutcome) { close(lost) })
			defer stop()
			select {
			case <-lost:
			case <-time.After(2 * time.Second):
				t.Fatal("the job kept running past the end of its lease")
			}
		})
	}
}

// stateSessionClient takes state writes only from the live session, and can
// lose the answer to the first one it takes.
type stateSessionClient struct {
	pb.EngineServiceClient
	live       string
	loseAnswer func()
	writes     []*pb.PutEntityStateRequest
}

func (c *stateSessionClient) GetEntityState(context.Context, *pb.GetEntityStateRequest, ...grpc.CallOption) (*pb.GetEntityStateResponse, error) {
	return &pb.GetEntityStateResponse{}, nil
}

func (c *stateSessionClient) PutEntityState(_ context.Context, req *pb.PutEntityStateRequest, _ ...grpc.CallOption) (*pb.PutEntityStateResponse, error) {
	c.writes = append(c.writes, req)
	if req.GetWorkerSessionId() != c.live {
		return nil, status.Error(codes.PermissionDenied, "worker session is not active")
	}
	if lose := c.loseAnswer; lose != nil {
		c.loseAnswer = nil
		lose()
		return nil, status.Error(codes.Unavailable, "connection reset")
	}
	return &pb.PutEntityStateResponse{NewVersion: 1}, nil
}

func TestRunScopedStateWritesOutliveTheirSession(t *testing.T) {
	for _, tc := range []struct {
		name string
		// prepare sets up how the session ends and returns the registrations
		// the write itself should ask for.
		prepare func(*stateSessionClient, *pullSession) int
	}{
		{"another caller replaces it between tries", func(c *stateSessionClient, s *pullSession) int {
			c.live = "session-1"
			c.loseAnswer = func() {
				c.live = "session-2"
				s.adopt(&pb.RegisterWorkerSessionResponse{WorkerSessionId: "session-2"})
			}
			return 0
		}},
		{"the write is the first to notice", func(c *stateSessionClient, _ *pullSession) int {
			c.live = "session-2"
			return 1
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &stateSessionClient{}
			registrations := 0
			session := newPullSession("session-1", func(context.Context) (*pb.RegisterWorkerSessionResponse, error) {
				registrations++
				return &pb.RegisterWorkerSessionResponse{WorkerSessionId: "session-2"}, nil
			})
			want := tc.prepare(client, session)
			ctx := newContext(withPullSession(context.Background(), session), Invocation{
				ID: "run", RunID: "run", LeaseID: "lease",
				Metadata: map[string]string{"worker_id": "worker", "worker_session_id": "session-1"},
			}, nil, "proj-1")
			if err := newEngineStateStore(client, "proj-1").Set(ctx, StateScopeRun, "run", "key", "value"); err != nil {
				t.Fatal(err)
			}
			if registrations != want {
				t.Fatalf("registrations = %d, want %d", registrations, want)
			}
			if len(client.writes) != 2 {
				t.Fatalf("writes = %d, want the first and its resend", len(client.writes))
			}
			first, second := client.writes[0], client.writes[1]
			if first.GetWorkerSessionId() != "session-1" || second.GetWorkerSessionId() != "session-2" {
				t.Fatalf("sessions = %q then %q", first.GetWorkerSessionId(), second.GetWorkerSessionId())
			}
			if first.GetOperationId() != second.GetOperationId() || string(first.GetStateJson()) != string(second.GetStateJson()) ||
				first.GetExpectedVersion() != second.GetExpectedVersion() || first.GetLeaseId() != second.GetLeaseId() {
				t.Fatalf("the resend changed the write: %v then %v", first, second)
			}
		})
	}
}
