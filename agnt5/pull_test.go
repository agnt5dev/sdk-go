package agnt5

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type testEngine struct {
	pb.UnimplementedEngineServiceServer

	mu             sync.Mutex
	job            *pb.JobAssignment
	jobs           []*pb.JobAssignment
	pollResponses  []*pb.PollJobResponse
	pollUpdates    <-chan *pb.PollJobResponse
	jobPolled      bool
	pollErrs       []error
	renewErrs      []error
	renewResults   []*pb.RenewJobLeaseResponse
	completeErrs   []error
	suspendErrs    []error
	capacityErrs   []error
	polled         chan *pb.PollJobRequest
	registered     chan *pb.RegisterWorkerSessionRequest
	completed      chan *pb.CompleteJobRequest
	suspended      chan *pb.SuspendActivationRequest
	renewed        chan *pb.RenewJobLeaseRequest
	appends        chan *pb.AppendRequest
	batches        chan *pb.AppendBatchRequest
	streamed       chan *pb.EventStreamMessage
	streamClosed   chan int64
	streamAckBlock <-chan struct{}
	protocolCaps   []string
	capacity       chan *pb.ReportWorkerCapacityRequest
	statePuts      chan *pb.PutEntityStateRequest
	statePutErrs   []error
	// appendBatch answers AppendBatch instead of accepting every record.
	appendBatch func(context.Context, *pb.AppendBatchRequest) error
	// runEnded accepts appends without writing them, as the runtime does with
	// a start that comes after its run's outcome.
	runEnded          bool
	completeWait      bool
	registerIDs       []string
	registerCall      int
	effectiveMinSlots uint32
	pollActive        atomic.Int32
	pollMax           atomic.Int32
}

func (s *testEngine) RegisterWorkerSession(_ context.Context, req *pb.RegisterWorkerSessionRequest) (*pb.RegisterWorkerSessionResponse, error) {
	s.registered <- req
	s.mu.Lock()
	sessionID := "session-1"
	if s.registerCall < len(s.registerIDs) {
		sessionID = s.registerIDs[s.registerCall]
	}
	s.registerCall++
	minSlots := s.effectiveMinSlots
	if minSlots == 0 {
		minSlots = 1
	}
	s.mu.Unlock()
	return &pb.RegisterWorkerSessionResponse{
		WorkerSessionId:               sessionID,
		ExpiresAtMs:                   999999,
		SupportedProtocolCapabilities: s.protocolCaps,
		EffectiveSlotPolicy: &pb.WorkerSlotPolicy{
			MinSlots:       minSlots,
			MaxSlots:       req.GetMaxSlots(),
			RampThrottleMs: 1,
		},
	}, nil
}

func (s *testEngine) PollJob(ctx context.Context, req *pb.PollJobRequest) (*pb.PollJobResponse, error) {
	if s.polled != nil {
		s.polled <- req
	}
	s.mu.Lock()
	if len(s.pollErrs) > 0 {
		err := s.pollErrs[0]
		s.pollErrs = s.pollErrs[1:]
		s.mu.Unlock()
		return nil, err
	}
	if len(s.pollResponses) > 0 {
		response := s.pollResponses[0]
		s.pollResponses = s.pollResponses[1:]
		s.mu.Unlock()
		return response, nil
	}
	if len(s.jobs) > 0 {
		job := s.jobs[0]
		s.jobs = s.jobs[1:]
		s.mu.Unlock()
		return &pb.PollJobResponse{Job: job}, nil
	}
	if !s.jobPolled {
		s.jobPolled = true
		job := s.job
		s.mu.Unlock()
		return &pb.PollJobResponse{Job: job}, nil
	}
	s.mu.Unlock()
	active := s.pollActive.Add(1)
	defer s.pollActive.Add(-1)
	for {
		maximum := s.pollMax.Load()
		if active <= maximum || s.pollMax.CompareAndSwap(maximum, active) {
			break
		}
	}
	select {
	case response := <-s.pollUpdates:
		return response, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *testEngine) Append(_ context.Context, req *pb.AppendRequest) (*pb.AppendResponse, error) {
	if s.appends != nil {
		s.appends <- req
	}
	return &pb.AppendResponse{Offset: uint64(len(s.appends)), TimestampNs: sourceTimestampNS(0)}, nil
}

func (s *testEngine) AppendBatch(ctx context.Context, req *pb.AppendBatchRequest) (*pb.AppendBatchResponse, error) {
	if s.appendBatch != nil {
		if err := s.appendBatch(ctx, req); err != nil {
			return nil, err
		}
	}
	if s.batches != nil {
		s.batches <- req
	}
	offsets := make([]uint64, len(req.GetRecords()))
	for i := range offsets {
		offsets[i] = uint64(i)
	}
	written := len(offsets)
	if s.runEnded {
		written = 0
	}
	return &pb.AppendBatchResponse{Offsets: offsets, WrittenCount: int32(written)}, nil
}

func (s *testEngine) EventStream(stream grpc.ClientStreamingServer[pb.EventStreamMessage, pb.EventStreamAck]) error {
	var count int64
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			if s.streamClosed != nil {
				s.streamClosed <- count
			}
			if s.streamAckBlock != nil {
				select {
				case <-s.streamAckBlock:
				case <-stream.Context().Done():
					return stream.Context().Err()
				}
			}
			return stream.SendAndClose(&pb.EventStreamAck{Success: true, EventsReceived: count})
		}
		if err != nil {
			return err
		}
		count++
		if s.streamed != nil {
			s.streamed <- msg
		}
	}
}

func (s *testEngine) CompleteJob(ctx context.Context, req *pb.CompleteJobRequest) (*pb.CompleteJobResponse, error) {
	s.completed <- req
	s.mu.Lock()
	if len(s.completeErrs) > 0 {
		err := s.completeErrs[0]
		s.completeErrs = s.completeErrs[1:]
		s.mu.Unlock()
		return nil, err
	}
	s.mu.Unlock()
	if s.completeWait {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return &pb.CompleteJobResponse{Acknowledged: true}, nil
}

func (s *testEngine) SuspendActivation(_ context.Context, req *pb.SuspendActivationRequest) (*pb.SuspendActivationResponse, error) {
	if s.suspended != nil {
		s.suspended <- req
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.suspendErrs) > 0 {
		err := s.suspendErrs[0]
		s.suspendErrs = s.suspendErrs[1:]
		if err != nil {
			return nil, err
		}
	}
	return &pb.SuspendActivationResponse{
		Accepted:     true,
		ActivationId: req.GetActivationId(),
		Attempt:      req.GetAttempt(),
	}, nil
}

func (s *testEngine) RenewJobLease(_ context.Context, req *pb.RenewJobLeaseRequest) (*pb.RenewJobLeaseResponse, error) {
	if s.renewed != nil {
		s.renewed <- req
	}
	s.mu.Lock()
	if len(s.renewErrs) > 0 {
		err := s.renewErrs[0]
		s.renewErrs = s.renewErrs[1:]
		s.mu.Unlock()
		return nil, err
	}
	if len(s.renewResults) > 0 {
		response := s.renewResults[0]
		s.renewResults = s.renewResults[1:]
		s.mu.Unlock()
		return response, nil
	}
	s.mu.Unlock()
	return &pb.RenewJobLeaseResponse{Renewed: true, LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli()}, nil
}

func TestWorkerRunPullSuppressesCompletionAfterDefiniteLeaseLoss(t *testing.T) {
	t.Setenv(envClaimTimeoutMS, "40")
	server := &testEngine{
		job: &pb.JobAssignment{
			JobId:         "run-renew-rejected",
			RunId:         "run-renew-rejected",
			ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
			ComponentName: "block",
			InputData:     []byte(`{}`),
			LeaseId:       "lease-rejected",
		},
		renewResults: []*pb.RenewJobLeaseResponse{{
			Renewed: false,
			Outcome: pb.LeaseRenewalOutcome_LEASE_RENEWAL_OUTCOME_AUTHORITY_LOST,
		}},
		registered: make(chan *pb.RegisterWorkerSessionRequest, 1),
		completed:  make(chan *pb.CompleteJobRequest, 1),
		renewed:    make(chan *pb.RenewJobLeaseRequest, 1),
		capacity:   make(chan *pb.ReportWorkerCapacityRequest, 1),
	}
	listener := newTestEngineListener(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithWorkerMode(WorkerModePull),
		WithCoordinatorEndpoint("http://bufnet"),
		WithMaxConcurrency(1),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	if err := RegisterFunction(worker, "block", func(ctx *Context, _ map[string]string) (map[string]string, error) {
		<-ctx.Done()
		return map[string]string{"late": "true"}, nil
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	<-server.renewed
	select {
	case completion := <-server.completed:
		t.Fatalf("stale completion was forwarded after authority loss: %#v", completion)
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("worker run: %v", err)
	}
}

func TestWorkerRunPullCancelsTheRevokedLeaseFromAParkedPoll(t *testing.T) {
	t.Setenv(envClaimTimeoutMS, "30000")
	t.Setenv(envMinSlots, "2")
	t.Setenv(envMaxSlots, "2")
	pollUpdates := make(chan *pb.PollJobResponse, 1)
	server := &testEngine{
		job: &pb.JobAssignment{
			JobId:            "run-1",
			RunId:            "run-1",
			ComponentType:    pb.ComponentType_COMPONENT_TYPE_FUNCTION,
			ComponentName:    "block",
			InputData:        []byte(`{}`),
			LeaseId:          "current-lease",
			LeaseExpiresAtMs: time.Now().Add(30 * time.Second).UnixMilli(),
		},
		pollUpdates:       pollUpdates,
		polled:            make(chan *pb.PollJobRequest, 8),
		registered:        make(chan *pb.RegisterWorkerSessionRequest, 1),
		completed:         make(chan *pb.CompleteJobRequest, 1),
		renewed:           make(chan *pb.RenewJobLeaseRequest, 1),
		capacity:          make(chan *pb.ReportWorkerCapacityRequest, 8),
		protocolCaps:      []string{leaseRevocationsV1Capability},
		effectiveMinSlots: 2,
	}
	listener := newTestEngineListener(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithWorkerMode(WorkerModePull),
		WithCoordinatorEndpoint("http://bufnet"),
		WithMaxConcurrency(2),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	started := make(chan struct{})
	cancelled := make(chan error, 1)
	if err := RegisterFunction(worker, "block", func(ctx *Context, _ map[string]string) (map[string]string, error) {
		close(started)
		<-ctx.Done()
		cancelled <- context.Cause(ctx)
		return nil, ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()

	select {
	case registration := <-server.registered:
		if !stringSliceContains(registration.GetSupportedProtocolCapabilities(), leaseRevocationsV1Capability) {
			t.Fatal("worker did not advertise lease revocations")
		}
	case <-ctx.Done():
		t.Fatal("worker did not register")
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("handler did not start")
	}
	for range 2 {
		select {
		case <-server.polled:
		case <-ctx.Done():
			t.Fatal("second pull slot did not park")
		}
	}

	pollUpdates <- &pb.PollJobResponse{RevokedRuns: []*pb.RevokedRun{{RunId: "run-1", LeaseId: "old-lease"}}}
	select {
	case err := <-cancelled:
		t.Fatalf("stale lease notice cancelled the current handler: %v", err)
	case <-server.polled:
	case <-ctx.Done():
		t.Fatal("second slot did not repoll after the stale notice")
	}
	select {
	case err := <-cancelled:
		t.Fatalf("stale lease notice cancelled the current handler: %v", err)
	default:
	}
	pollUpdates <- &pb.PollJobResponse{RevokedRuns: []*pb.RevokedRun{{RunId: "run-1", LeaseId: "current-lease"}}}
	select {
	case err := <-cancelled:
		if !errors.Is(err, errPullLeaseRevoked) {
			t.Fatalf("handler cancellation cause: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("matching lease notice did not cancel the handler")
	}

	// Both slots return to polling once the revoked handler has unwound.
	for range 2 {
		select {
		case <-server.polled:
		case <-ctx.Done():
			t.Fatal("revoked slot did not return to polling")
		}
	}
	select {
	case completion := <-server.completed:
		t.Fatalf("revoked lease was completed: %v", completion)
	case <-server.renewed:
		t.Fatal("handler cancellation waited until lease renewal")
	default:
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("worker run: %v", err)
	}
}

func (s *testEngine) GetEntityState(_ context.Context, _ *pb.GetEntityStateRequest) (*pb.GetEntityStateResponse, error) {
	return &pb.GetEntityStateResponse{Found: false}, nil
}

func (s *testEngine) PutEntityState(_ context.Context, req *pb.PutEntityStateRequest) (*pb.PutEntityStateResponse, error) {
	if s.statePuts != nil {
		s.statePuts <- req
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.statePutErrs) > 0 {
		err := s.statePutErrs[0]
		s.statePutErrs = s.statePutErrs[1:]
		if err != nil {
			return nil, err
		}
	}
	return &pb.PutEntityStateResponse{NewVersion: req.GetExpectedVersion() + 1}, nil
}

func (s *testEngine) ReportWorkerCapacity(_ context.Context, req *pb.ReportWorkerCapacityRequest) (*pb.ReportWorkerCapacityResponse, error) {
	s.capacity <- req
	s.mu.Lock()
	if len(s.capacityErrs) > 0 {
		err := s.capacityErrs[0]
		s.capacityErrs = s.capacityErrs[1:]
		s.mu.Unlock()
		return nil, err
	}
	s.mu.Unlock()
	return &pb.ReportWorkerCapacityResponse{Accepted: true, RecordedAtMs: sourceTimestampNS(0) / int64(time.Millisecond)}, nil
}

func TestWorkerRunDefaultsToPullAndCompletesPolledJob(t *testing.T) {
	t.Setenv(envWorkerMode, "")
	if err := os.Unsetenv(envWorkerMode); err != nil {
		t.Fatal(err)
	}
	server := &testEngine{
		job: &pb.JobAssignment{
			JobId:         "run-pull",
			RunId:         "run-pull",
			ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
			ComponentName: "greet",
			InputData:     []byte(`{"name":"Ada"}`),
			Metadata:      map[string]string{"request_id": "req-pull"},
			Attempt:       1,
			LeaseId:       "lease-pull",
		},
		registered: make(chan *pb.RegisterWorkerSessionRequest, 1),
		completed:  make(chan *pb.CompleteJobRequest, 1),
		appends:    make(chan *pb.AppendRequest, 4),
		batches:    make(chan *pb.AppendBatchRequest, 2),
		capacity:   make(chan *pb.ReportWorkerCapacityRequest, 2),
	}
	listener := newTestEngineListener(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithCoordinatorEndpoint("http://bufnet"),
		WithMaxConcurrency(2),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	if err := RegisterFunction(worker, "greet", func(_ *Context, in dispatchGreetInput) (dispatchGreetOutput, error) {
		return dispatchGreetOutput{Message: "hello " + in.Name}, nil
	}); err != nil {
		t.Fatal(err)
	}
	const customScorerName = "custom_quality_registration_contract"
	if err := RegisterScorer(worker, ScorerConfig{
		Name:  customScorerName,
		Scope: ScorerScopeItem,
		Handler: func(context.Context, ScorerRequest) (ScorerResult, error) {
			return ScorerResult{Score: 1, Passed: true}, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { DefaultScorerRegistry().removeCustom(customScorerName) })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()

	registration := <-server.registered
	if registration.GetWorkerId() != "worker-pull" ||
		registration.GetProjectId() != "proj-1" ||
		registration.GetDeploymentId() != "dep-1" ||
		registration.GetMaxSlots() != 2 {
		t.Fatalf("registration: %#v", registration)
	}
	components := make(map[string]*pb.ComponentInfo)
	for _, component := range registration.GetComponents() {
		components[component.GetName()] = component
	}
	if components["greet"].GetComponentType() != pb.ComponentType_COMPONENT_TYPE_FUNCTION ||
		components[customScorerName].GetComponentType() != pb.ComponentType_COMPONENT_TYPE_SCORER ||
		components["llm_judge"].GetComponentType() != pb.ComponentType_COMPONENT_TYPE_SCORER {
		t.Fatalf("components: %#v", components)
	}
	if _, ok := components[customScorerName].GetMetadata()["source"]; ok {
		t.Fatalf("custom scorer has system source marker: %#v", components[customScorerName].GetMetadata())
	}
	builtInNames := append([]string{}, BuiltInDeterministicScorerNames...)
	builtInNames = append(builtInNames, BuiltInJudgeScorerNames...)
	for _, name := range builtInNames {
		component := components[name]
		if component == nil || component.GetComponentType() != pb.ComponentType_COMPONENT_TYPE_SCORER {
			t.Fatalf("built-in scorer %q missing from worker registration: %#v", name, components)
		}
		if component.GetMetadata()["source"] != "agnt5_builtin" {
			t.Fatalf("built-in scorer %q source metadata: %#v", name, component.GetMetadata())
		}
		if _, ok := component.GetMetadata()["agnt5_builtin"]; ok {
			t.Fatalf("built-in scorer %q has duplicate marker: %#v", name, component.GetMetadata())
		}
		if _, ok := component.GetMetadata()["agnt5.builtin"]; ok {
			t.Fatalf("built-in scorer %q has legacy marker: %#v", name, component.GetMetadata())
		}
		if _, ok := component.GetConfig()["builtin"]; ok {
			t.Fatalf("built-in scorer %q has duplicate config marker: %#v", name, component.GetConfig())
		}
	}

	completion := <-server.completed
	cancel()
	if completion.GetJobId() != "run-pull" ||
		completion.GetWorkerId() != "worker-pull" ||
		!completion.GetSuccess() ||
		completion.GetProjectId() != "proj-1" ||
		completion.GetLeaseId() != "lease-pull" ||
		completion.GetWorkerSessionId() != "session-1" ||
		completion.Attempt == nil ||
		completion.GetAttempt() != 1 {
		t.Fatalf("completion: %#v", completion)
	}
	var output dispatchGreetOutput
	if err := json.Unmarshal(completion.GetOutputData(), &output); err != nil {
		t.Fatalf("decode output: %v", err)
	}
	if output.Message != "hello Ada" {
		t.Fatalf("output: %#v", output)
	}

	// Without the lifecycle capability the started pair still travels as one
	// acknowledged batch and the completion as its own append.
	var batch *pb.AppendBatchRequest
	select {
	case batch = <-server.batches:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for the started batch")
	}
	var batchTypes []string
	for _, record := range batch.GetRecords() {
		batchTypes = append(batchTypes, record.GetEventType())
	}
	if !reflect.DeepEqual(batchTypes, []string{"run.started", "function.started"}) {
		t.Fatalf("started batch = %#v", batchTypes)
	}
	eventTypes := collectAppendTypes(t, server.appends, 1)
	if eventTypes[0] != "function.completed" {
		t.Fatalf("event types = %#v", eventTypes)
	}

	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("worker run: %v", err)
	}
}

func TestWorkerRunPullRampsPollSlotsAboveMinimum(t *testing.T) {
	t.Setenv(envMinSlots, "2")
	t.Setenv(envMaxSlots, "8")
	jobs := make([]*pb.JobAssignment, 4)
	for i := range jobs {
		id := fmt.Sprintf("run-ramp-%d", i)
		jobs[i] = &pb.JobAssignment{
			JobId:         id,
			RunId:         id,
			ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
			ComponentName: "block",
			InputData:     []byte(`{}`),
			LeaseId:       "lease-" + id,
		}
	}
	server := &testEngine{
		jobs:              jobs,
		polled:            make(chan *pb.PollJobRequest, 12),
		registered:        make(chan *pb.RegisterWorkerSessionRequest, 1),
		completed:         make(chan *pb.CompleteJobRequest, 8),
		capacity:          make(chan *pb.ReportWorkerCapacityRequest, 2),
		effectiveMinSlots: 2,
	}
	listener := newTestEngineListener(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithWorkerMode(WorkerModePull),
		WithCoordinatorEndpoint("http://bufnet"),
		WithMaxConcurrency(8),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	if err := RegisterFunction(worker, "block", func(ctx *Context, _ map[string]string) (map[string]string, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()
	<-server.registered
	deadline := time.Now().Add(time.Second)
	for server.pollMax.Load() < 4 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := server.pollMax.Load(); got < 4 {
		t.Fatalf("maximum concurrent parked polls = %d, want at least 4", got)
	}
	cancel()
	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("worker run: %v", err)
	}
}

func TestWorkerRunPullAppliesNegotiatedScaleUpWithinMaximum(t *testing.T) {
	job := &pb.JobAssignment{
		JobId:         "run-server-scale-up",
		RunId:         "run-server-scale-up",
		ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
		ComponentName: "block",
		InputData:     []byte(`{}`),
		LeaseId:       "lease-server-scale-up",
	}
	server := &testEngine{
		pollResponses: []*pb.PollJobResponse{{
			Job: job,
			SlotScaling: &pb.SlotScalingHint{
				Decision:       pb.SlotScalingDecision_SLOT_SCALING_DECISION_SCALE_UP,
				SuggestedDelta: 99,
			},
		}},
		protocolCaps: []string{serverSlotScalingV1Capability},
		polled:       make(chan *pb.PollJobRequest, 12),
		registered:   make(chan *pb.RegisterWorkerSessionRequest, 1),
		completed:    make(chan *pb.CompleteJobRequest, 1),
		capacity:     make(chan *pb.ReportWorkerCapacityRequest, 2),
	}
	listener := newTestEngineListener(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithWorkerMode(WorkerModePull),
		WithCoordinatorEndpoint("http://bufnet"),
		WithMaxConcurrency(4),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	if err := RegisterFunction(worker, "block", func(ctx *Context, _ map[string]string) (map[string]string, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	registration := <-server.registered
	if !stringSliceContains(registration.GetSupportedProtocolCapabilities(), serverSlotScalingV1Capability) {
		t.Fatalf("registration does not advertise slot scaling: %v", registration.GetSupportedProtocolCapabilities())
	}
	deadline := time.Now().Add(time.Second)
	for server.pollMax.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := server.pollMax.Load(); got != 3 {
		t.Fatalf("concurrent parked polls after bounded scale-up = %d, want 3", got)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("worker run: %v", err)
	}
}

func TestWorkerRunPullRetriesTransientPollErrors(t *testing.T) {
	server := &testEngine{
		job: &pb.JobAssignment{
			JobId:         "run-poll-retry",
			RunId:         "run-poll-retry",
			ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
			ComponentName: "greet",
			InputData:     []byte(`{"name":"Ada"}`),
			LeaseId:       "lease-poll-retry",
		},
		pollErrs:   []error{errors.New("temporary poll failure")},
		polled:     make(chan *pb.PollJobRequest, 2),
		registered: make(chan *pb.RegisterWorkerSessionRequest, 1),
		completed:  make(chan *pb.CompleteJobRequest, 1),
		capacity:   make(chan *pb.ReportWorkerCapacityRequest, 2),
	}
	listener := newTestEngineListener(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithWorkerMode(WorkerModePull),
		WithCoordinatorEndpoint("http://bufnet"),
		WithMaxConcurrency(1),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	if err := RegisterFunction(worker, "greet", func(_ *Context, in dispatchGreetInput) (dispatchGreetOutput, error) {
		return dispatchGreetOutput{Message: "hello " + in.Name}, nil
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()
	<-server.registered
	<-server.polled
	<-server.polled
	completion := <-server.completed
	cancel()
	if !completion.GetSuccess() || completion.GetJobId() != "run-poll-retry" {
		t.Fatalf("completion: %#v", completion)
	}
	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("worker run: %v", err)
	}
}

func TestWorkerRunPullReregistersRejectedSession(t *testing.T) {
	server := &testEngine{
		job: &pb.JobAssignment{
			JobId:         "run-session-replaced",
			RunId:         "run-session-replaced",
			ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
			ComponentName: "greet",
			InputData:     []byte(`{"name":"Ada"}`),
			LeaseId:       "lease-session-2",
		},
		pollErrs: []error{
			status.Error(codes.PermissionDenied, "worker session is not active"),
			status.Error(codes.PermissionDenied, "worker session is not active"),
			status.Error(codes.PermissionDenied, "worker session is not active"),
		},
		registerIDs: []string{"session-1", "session-2"},
		polled:      make(chan *pb.PollJobRequest, 4),
		registered:  make(chan *pb.RegisterWorkerSessionRequest, 2),
		completed:   make(chan *pb.CompleteJobRequest, 1),
		capacity:    make(chan *pb.ReportWorkerCapacityRequest, 4),
	}
	listener := newTestEngineListener(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithWorkerMode(WorkerModePull),
		WithCoordinatorEndpoint("http://bufnet"),
		WithMaxConcurrency(1),
		WithReconnectBackoff(0, 0),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	if err := RegisterFunction(worker, "greet", func(_ *Context, in dispatchGreetInput) (dispatchGreetOutput, error) {
		return dispatchGreetOutput{Message: "hello " + in.Name}, nil
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()
	<-server.registered
	firstPoll := <-server.polled
	secondRejectedPoll := <-server.polled
	thirdRejectedPoll := <-server.polled
	<-server.registered
	replacementPoll := <-server.polled
	completion := <-server.completed
	cancel()

	if firstPoll.GetWorkerSessionId() != "session-1" {
		t.Fatalf("first poll session = %q, want session-1", firstPoll.GetWorkerSessionId())
	}
	if secondRejectedPoll.GetWorkerSessionId() != "session-1" ||
		thirdRejectedPoll.GetWorkerSessionId() != "session-1" {
		t.Fatalf("rejected polls did not retain session-1: %#v %#v", secondRejectedPoll, thirdRejectedPoll)
	}
	if replacementPoll.GetWorkerSessionId() != "session-2" {
		t.Fatalf("replacement poll session = %q, want session-2", replacementPoll.GetWorkerSessionId())
	}
	if completion.GetWorkerSessionId() != "session-2" {
		t.Fatalf("completion session = %q, want session-2", completion.GetWorkerSessionId())
	}
	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("worker run: %v", err)
	}
}

func TestWorkerRunPullKeepsSessionAfterTransientPermissionDenied(t *testing.T) {
	server := &testEngine{
		job: &pb.JobAssignment{
			JobId:         "run-transient-session-reject",
			RunId:         "run-transient-session-reject",
			ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
			ComponentName: "greet",
			InputData:     []byte(`{"name":"Ada"}`),
			LeaseId:       "lease-session-1",
		},
		pollErrs: []error{
			status.Error(codes.PermissionDenied, "gossip route still converging"),
		},
		registerIDs: []string{"session-1", "unexpected-session-2"},
		polled:      make(chan *pb.PollJobRequest, 3),
		registered:  make(chan *pb.RegisterWorkerSessionRequest, 2),
		completed:   make(chan *pb.CompleteJobRequest, 1),
		capacity:    make(chan *pb.ReportWorkerCapacityRequest, 4),
	}
	listener := newTestEngineListener(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithWorkerMode(WorkerModePull),
		WithCoordinatorEndpoint("http://bufnet"),
		WithMaxConcurrency(1),
		WithReconnectBackoff(0, 0),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	if err := RegisterFunction(worker, "greet", func(_ *Context, in dispatchGreetInput) (dispatchGreetOutput, error) {
		return dispatchGreetOutput{Message: "hello " + in.Name}, nil
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()
	<-server.registered
	rejectedPoll := <-server.polled
	successfulPoll := <-server.polled
	completion := <-server.completed
	cancel()

	if rejectedPoll.GetWorkerSessionId() != "session-1" ||
		successfulPoll.GetWorkerSessionId() != "session-1" {
		t.Fatalf("poll session changed after one rejection: %#v %#v", rejectedPoll, successfulPoll)
	}
	if completion.GetWorkerSessionId() != "session-1" {
		t.Fatalf("completion session = %q, want session-1", completion.GetWorkerSessionId())
	}
	select {
	case registration := <-server.registered:
		t.Fatalf("unexpected re-registration after one rejection: %#v", registration)
	default:
	}
	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("worker run: %v", err)
	}
}

func TestWorkerRunPullReregistersImmediatelyAfterPermissionDeniedRenewal(t *testing.T) {
	// The lease runs on the real clock: one of a few milliseconds can end before
	// the refused renewal is back, and a lost lease asks for no new session.
	t.Setenv(envClaimTimeoutMS, "900")
	denied := status.Error(codes.PermissionDenied, "worker session is not active")
	server := &testEngine{
		job: &pb.JobAssignment{
			JobId:         "run-renew-session-replaced",
			RunId:         "run-renew-session-replaced",
			ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
			ComponentName: "block",
			InputData:     []byte(`{}`),
			Metadata:      map[string]string{"lease_timeout_ms": "999999999"},
			LeaseId:       "lease-session-1",
		},
		renewErrs:   []error{denied, denied, denied},
		registerIDs: []string{"session-1", "session-2"},
		registered:  make(chan *pb.RegisterWorkerSessionRequest, 2),
		completed:   make(chan *pb.CompleteJobRequest, 2),
		renewed:     make(chan *pb.RenewJobLeaseRequest, 3),
		capacity:    make(chan *pb.ReportWorkerCapacityRequest, 4),
	}
	listener := newTestEngineListener(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithWorkerMode(WorkerModePull),
		WithCoordinatorEndpoint("http://bufnet"),
		WithMaxConcurrency(1),
		WithReconnectBackoff(0, 0),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	if err := RegisterFunction(worker, "block", func(ctx *Context, _ map[string]string) (map[string]string, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()
	<-server.registered
	renewal := <-server.renewed
	if renewal.GetWorkerSessionId() != "session-1" {
		t.Fatalf("renewal session = %q, want session-1", renewal.GetWorkerSessionId())
	}
	<-server.registered
	cancel()

	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("worker run: %v", err)
	}
}

func TestWorkerRunPullCompletesUnderANewSessionAfterItsOwnExpires(t *testing.T) {
	denied := status.Error(codes.PermissionDenied, "worker session is not active")
	server := &testEngine{
		job: &pb.JobAssignment{
			JobId:         "run-complete-session-replaced",
			RunId:         "run-complete-session-replaced",
			ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
			ComponentName: "greet",
			InputData:     []byte(`{"name":"Ada"}`),
			LeaseId:       "lease-session-1",
		},
		completeErrs: []error{denied},
		registerIDs:  []string{"session-1", "session-2"},
		registered:   make(chan *pb.RegisterWorkerSessionRequest, 2),
		completed:    make(chan *pb.CompleteJobRequest, 3),
		capacity:     make(chan *pb.ReportWorkerCapacityRequest, 4),
	}
	listener := newTestEngineListener(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithWorkerMode(WorkerModePull),
		WithCoordinatorEndpoint("http://bufnet"),
		WithMaxConcurrency(1),
		WithReconnectBackoff(0, 0),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	if err := RegisterFunction(worker, "greet", func(_ *Context, in dispatchGreetInput) (dispatchGreetOutput, error) {
		return dispatchGreetOutput{Message: "hello " + in.Name}, nil
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()
	<-server.registered
	for i, want := range []string{"session-1", "session-2"} {
		completion := <-server.completed
		if completion.GetWorkerSessionId() != want {
			t.Fatalf("completion %d session = %q, want %s", i, completion.GetWorkerSessionId(), want)
		}
		if completion.GetLeaseId() != "lease-session-1" || !completion.GetSuccess() {
			t.Fatalf("completion %d = %v, want the job's own result under its own lease", i, completion)
		}
	}
	<-server.registered
	cancel()

	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("worker run: %v", err)
	}
}

func TestWorkerRunPullContinuesAfterFencedCompletion(t *testing.T) {
	fenced := status.Error(codes.FailedPrecondition, "lease fence no longer owns the run")
	server := &testEngine{
		jobs: []*pb.JobAssignment{
			{
				JobId:         "run-fenced-completion",
				RunId:         "run-fenced-completion",
				ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
				ComponentName: "greet",
				InputData:     []byte(`{"name":"Ada"}`),
				LeaseId:       "lease-stale",
			},
			{
				JobId:         "run-after-fenced-completion",
				RunId:         "run-after-fenced-completion",
				ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
				ComponentName: "greet",
				InputData:     []byte(`{"name":"Grace"}`),
				LeaseId:       "lease-current",
			},
		},
		completeErrs: []error{fenced},
		registerIDs:  []string{"session-1", "unexpected-session-2"},
		registered:   make(chan *pb.RegisterWorkerSessionRequest, 2),
		completed:    make(chan *pb.CompleteJobRequest, 4),
		capacity:     make(chan *pb.ReportWorkerCapacityRequest, 4),
	}
	listener := newTestEngineListener(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithWorkerMode(WorkerModePull),
		WithCoordinatorEndpoint("http://bufnet"),
		WithMaxConcurrency(1),
		WithReconnectBackoff(0, 0),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	if err := RegisterFunction(worker, "greet", func(_ *Context, in dispatchGreetInput) (dispatchGreetOutput, error) {
		return dispatchGreetOutput{Message: "hello " + in.Name}, nil
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	<-server.registered
	first := <-server.completed
	second := <-server.completed
	if first.GetJobId() != "run-fenced-completion" {
		t.Fatalf("first completion job = %q", first.GetJobId())
	}
	if second.GetJobId() != "run-after-fenced-completion" {
		t.Fatalf("worker retried or stopped after fenced completion; next completion job = %q", second.GetJobId())
	}
	if second.GetWorkerSessionId() != "session-1" {
		t.Fatalf("worker replaced a healthy session after fenced completion: %q", second.GetWorkerSessionId())
	}
	select {
	case registration := <-server.registered:
		t.Fatalf("unexpected re-registration after fenced completion: %#v", registration)
	default:
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("worker run: %v", err)
	}
}

func TestReportPullCapacitySignalsRepeatedPermissionDenied(t *testing.T) {
	denied := status.Error(codes.PermissionDenied, "worker session is not active")
	server := &testEngine{
		capacityErrs: []error{denied, denied, denied},
		capacity:     make(chan *pb.ReportWorkerCapacityRequest, 3),
	}
	client := newTestEngineClient(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
	)
	config := pullSlotConfig{minSlots: 1, maxSlots: 1}
	var openPollSlots atomic.Uint32
	var activeSlots atomic.Uint32
	var desiredSlots atomic.Uint32
	desiredSlots.Store(1)
	sessionFailures := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go worker.reportPullCapacity(
		ctx,
		client,
		newPullSession("session-1", nil),
		config,
		&openPollSlots,
		&activeSlots,
		&desiredSlots,
		time.Millisecond,
		sessionFailures,
	)

	select {
	case err := <-sessionFailures:
		if status.Code(errors.Unwrap(err)) != codes.PermissionDenied {
			t.Fatalf("session failure = %v, want PermissionDenied", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for capacity session failure")
	}
	for i := 0; i < sessionRejectThreshold; i++ {
		report := <-server.capacity
		if report.GetWorkerSessionId() != "session-1" {
			t.Fatalf("capacity report %d session = %q", i, report.GetWorkerSessionId())
		}
	}
}

func TestWorkerRunPullRenewsLongRunningLease(t *testing.T) {
	t.Setenv(envClaimTimeoutMS, "20")
	server := &testEngine{
		job: &pb.JobAssignment{
			JobId:         "run-renew",
			RunId:         "run-renew",
			ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
			ComponentName: "block",
			InputData:     []byte(`{}`),
			Metadata:      map[string]string{"lease_timeout_ms": "1"},
			LeaseId:       "lease-renew",
		},
		registered: make(chan *pb.RegisterWorkerSessionRequest, 1),
		completed:  make(chan *pb.CompleteJobRequest, 1),
		renewed:    make(chan *pb.RenewJobLeaseRequest, 1),
		capacity:   make(chan *pb.ReportWorkerCapacityRequest, 2),
	}
	listener := newTestEngineListener(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithWorkerMode(WorkerModePull),
		WithCoordinatorEndpoint("http://bufnet"),
		WithMaxConcurrency(1),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	renewed := make(chan struct{})
	if err := RegisterFunction(worker, "block", func(_ *Context, _ map[string]string) (map[string]string, error) {
		<-renewed
		return map[string]string{"ok": "true"}, nil
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()
	<-server.registered
	renewal := <-server.renewed
	close(renewed)
	completion := <-server.completed
	cancel()
	if renewal.GetRunId() != "run-renew" ||
		renewal.GetLeaseId() != "lease-renew" ||
		renewal.GetLeaseTimeoutMs() != 20 {
		t.Fatalf("renewal: %#v", renewal)
	}
	if completion.GetLeaseId() != "lease-renew" || !completion.GetSuccess() {
		t.Fatalf("completion: %#v", completion)
	}
	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("worker run: %v", err)
	}
}

func TestWorkerRunPullContinuesLeaseRenewalAfterTransientError(t *testing.T) {
	t.Setenv(envClaimTimeoutMS, "20")
	server := &testEngine{
		job: &pb.JobAssignment{
			JobId:         "run-renew-retry",
			RunId:         "run-renew-retry",
			ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
			ComponentName: "block",
			InputData:     []byte(`{}`),
			Metadata:      map[string]string{"lease_timeout_ms": "999999999"},
			LeaseId:       "lease-renew-retry",
		},
		renewErrs:  []error{errors.New("temporary renew failure")},
		registered: make(chan *pb.RegisterWorkerSessionRequest, 1),
		completed:  make(chan *pb.CompleteJobRequest, 1),
		renewed:    make(chan *pb.RenewJobLeaseRequest, 2),
		capacity:   make(chan *pb.ReportWorkerCapacityRequest, 2),
	}
	listener := newTestEngineListener(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithWorkerMode(WorkerModePull),
		WithCoordinatorEndpoint("http://bufnet"),
		WithMaxConcurrency(1),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	renewedTwice := make(chan struct{})
	if err := RegisterFunction(worker, "block", func(_ *Context, _ map[string]string) (map[string]string, error) {
		<-renewedTwice
		return map[string]string{"ok": "true"}, nil
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()
	<-server.registered
	first := <-server.renewed
	second := <-server.renewed
	close(renewedTwice)
	completion := <-server.completed
	cancel()
	if first.GetRunId() != "run-renew-retry" || second.GetRunId() != "run-renew-retry" {
		t.Fatalf("renewals: %#v %#v", first, second)
	}
	if completion.GetLeaseId() != "lease-renew-retry" || !completion.GetSuccess() {
		t.Fatalf("completion: %#v", completion)
	}
	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("worker run: %v", err)
	}
}

func TestWorkerRunPullStreamsSSEEvents(t *testing.T) {
	server := &testEngine{
		job: &pb.JobAssignment{
			JobId:         "run-pull-stream",
			RunId:         "run-pull-stream",
			ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
			ComponentName: "greet",
			InputData:     []byte(`{"name":"Ada"}`),
			Metadata:      map[string]string{"stream_mode": "full"},
			LeaseId:       "lease-pull-stream",
		},
		registered:   make(chan *pb.RegisterWorkerSessionRequest, 1),
		completed:    make(chan *pb.CompleteJobRequest, 1),
		streamed:     make(chan *pb.EventStreamMessage, 1),
		streamClosed: make(chan int64, 1),
		capacity:     make(chan *pb.ReportWorkerCapacityRequest, 2),
	}
	listener := newTestEngineListener(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithWorkerMode(WorkerModePull),
		WithCoordinatorEndpoint("http://bufnet"),
		WithMaxConcurrency(1),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	releaseHandler := make(chan struct{})
	if err := RegisterFunction(worker, "greet", func(ctx *Context, in dispatchGreetInput) (dispatchGreetOutput, error) {
		ctx.Output("hello " + in.Name)
		<-releaseHandler
		return dispatchGreetOutput{Message: "done"}, nil
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()
	<-server.registered
	streamed := <-server.streamed
	select {
	case completion := <-server.completed:
		t.Fatalf("job completed before streaming handler returned: %#v", completion)
	default:
	}
	close(releaseHandler)
	select {
	case count := <-server.streamClosed:
		if count != 1 {
			t.Fatalf("flushed event count = %d, want 1", count)
		}
	case completion := <-server.completed:
		t.Fatalf("job completed before event stream flush: %#v", completion)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for event stream flush")
	}
	completion := <-server.completed
	cancel()
	if streamed.GetRunId() != "run-pull-stream" ||
		streamed.GetEventType() != EventTypeOutputDelta ||
		streamed.GetWorkerId() != "worker-pull" {
		t.Fatalf("streamed event: %#v", streamed)
	}
	if completion.GetLeaseId() != "lease-pull-stream" || !completion.GetSuccess() {
		t.Fatalf("completion: %#v", completion)
	}
	if got := completion.GetMetadata()["completion_event_type"]; got != "run.completed" {
		t.Fatalf("completion_event_type = %q, want run.completed", got)
	}
	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("worker run: %v", err)
	}
}

func TestDispatchRequestFromJobStampsPullDispatchMode(t *testing.T) {
	request := dispatchRequestFromJob(&pb.JobAssignment{
		JobId:    "job-1",
		RunId:    "run-1",
		Metadata: map[string]string{"source": "test", "dispatch_mode": "push"},
		LeaseId:  "lease-1",
	}, "svc")

	if got := request.GetMetadata()["dispatch_mode"]; got != "pull" {
		t.Fatalf("dispatch_mode = %q, want pull", got)
	}
	if got := request.GetMetadata()["source"]; got != "test" {
		t.Fatalf("source = %q, want test", got)
	}
}

func TestPullRampSpawnCount(t *testing.T) {
	for _, test := range []struct {
		total  uint32
		active uint32
		max    uint32
		want   uint32
	}{
		{total: 2, active: 1, max: 10, want: 0},
		{total: 2, active: 2, max: 10, want: 2},
		{total: 4, active: 4, max: 10, want: 4},
		{total: 8, active: 8, max: 10, want: 2},
		{total: 10, active: 8, max: 10, want: 0},
	} {
		if got := pullRampSpawnCount(test.total, test.active, test.max); got != test.want {
			t.Fatalf("pullRampSpawnCount(%d, %d, %d) = %d, want %d", test.total, test.active, test.max, got, test.want)
		}
	}
}

func TestNegotiatedServerSlotScalingHint(t *testing.T) {
	up := &pb.SlotScalingHint{
		Decision:       pb.SlotScalingDecision_SLOT_SCALING_DECISION_SCALE_UP,
		SuggestedDelta: 3,
	}
	if hint := negotiatedServerSlotScalingHint(false, up); hint != nil {
		t.Fatalf("unnegotiated hint = %#v, want nil", hint)
	}
	if hint := negotiatedServerSlotScalingHint(true, nil); hint != nil {
		t.Fatalf("absent hint = %#v, want nil", hint)
	}
	if hint := negotiatedServerSlotScalingHint(true, up); hint == nil ||
		hint.decision != pb.SlotScalingDecision_SLOT_SCALING_DECISION_SCALE_UP || hint.delta != 3 {
		t.Fatalf("negotiated scale-up hint = %#v", hint)
	}
	malformed := &pb.SlotScalingHint{Decision: pb.SlotScalingDecision_SLOT_SCALING_DECISION_SCALE_DOWN}
	if hint := negotiatedServerSlotScalingHint(true, malformed); hint == nil ||
		hint.decision != pb.SlotScalingDecision_SLOT_SCALING_DECISION_HOLD {
		t.Fatalf("zero-delta scale hint must fail safe to HOLD: %#v", hint)
	}
}

func TestPullHintSpawnCountIsBoundedAndSuppressesFallback(t *testing.T) {
	up := &serverSlotScalingHint{
		decision: pb.SlotScalingDecision_SLOT_SCALING_DECISION_SCALE_UP,
		delta:    4,
	}
	if got := pullHintSpawnCount(7, 7, 8, up); got != 1 {
		t.Fatalf("bounded scale-up spawn = %d, want 1", got)
	}
	hold := &serverSlotScalingHint{decision: pb.SlotScalingDecision_SLOT_SCALING_DECISION_HOLD}
	if got := pullHintSpawnCount(2, 2, 8, hold); got != 0 {
		t.Fatalf("HOLD spawn = %d, want 0", got)
	}
	if got := pullHintSpawnCount(2, 2, 8, nil); got != 2 {
		t.Fatalf("legacy fallback spawn = %d, want 2", got)
	}
}

func TestServerSlotScalingGateCollapsesDuplicateChanges(t *testing.T) {
	gate := &serverSlotScalingGate{throttle: time.Hour}
	if !gate.tryChange() {
		t.Fatal("first server slot change must be admitted")
	}
	if gate.tryChange() {
		t.Fatal("duplicate server slot change inside throttle window must be suppressed")
	}
}

func TestRunPullSlotRetiresOnNegotiatedScaleDown(t *testing.T) {
	server := &testEngine{
		pollResponses: []*pb.PollJobResponse{{
			SlotScaling: &pb.SlotScalingHint{
				Decision:       pb.SlotScalingDecision_SLOT_SCALING_DECISION_SCALE_DOWN,
				SuggestedDelta: 1,
			},
		}},
		polled: make(chan *pb.PollJobRequest, 1),
	}
	client := newTestEngineClient(t, server)
	worker := NewWorker("svc", WithWorkerID("worker-pull"), WithProjectID("proj-1"))
	if err := worker.applyProtocolNegotiation([]string{serverSlotScalingV1Capability}, nil); err != nil {
		t.Fatal(err)
	}
	config := pullSlotConfig{minSlots: 1, maxSlots: 4, claimTimeoutMS: 100, rampThrottle: time.Millisecond}
	var openPollSlots atomic.Uint32
	var activeSlots atomic.Uint32
	var totalSlots atomic.Uint32
	totalSlots.Store(2)
	retired, err := worker.runPullSlot(
		context.Background(), client, newPullSession("session-1", nil), config, 1,
		&openPollSlots, &activeSlots, &totalSlots,
		make(chan pullSlotEvent, 1),
	)
	if err != nil || !retired {
		t.Fatalf("scale-down result: retired=%v err=%v", retired, err)
	}
	if got := totalSlots.Load(); got != 1 {
		t.Fatalf("total slots after scale-down = %d, want 1", got)
	}
}

func TestTryRetirePullSlotPreservesIdleFloor(t *testing.T) {
	var totalSlots atomic.Uint32
	var activeSlots atomic.Uint32
	totalSlots.Store(5)
	activeSlots.Store(2)

	if !tryRetirePullSlot(&totalSlots, &activeSlots, 2) {
		t.Fatal("expected surplus slot to retire")
	}
	if got := totalSlots.Load(); got != 4 {
		t.Fatalf("total slots after retirement = %d, want 4", got)
	}
	if tryRetirePullSlot(&totalSlots, &activeSlots, 2) {
		t.Fatal("retirement must preserve two idle slots")
	}
}

func TestIsTerminalPullResponseRecognizesPausedLifecycle(t *testing.T) {
	for _, eventType := range []string{"run.paused", "workflow.paused"} {
		t.Run(eventType, func(t *testing.T) {
			if !isTerminalPullResponse(&pb.DispatchComponentResponse{EventType: eventType}) {
				t.Fatalf("%s should terminate a parked pull job", eventType)
			}
		})
	}
	if isTerminalPullResponse(&pb.DispatchComponentResponse{
		EventType:    "run.cancelled",
		ErrorMessage: "cancelled",
	}) {
		t.Fatal("run.cancelled is authored by the control plane, not CompleteJob")
	}
}

func TestCompletePolledJobRejectsMismatchedLease(t *testing.T) {
	worker := NewWorker("svc", WithWorkerID("worker-pull"), WithProjectID("proj-1"))
	err := worker.completePolledJob(context.Background(), nil, newPullSession("session-1", nil),
		&pb.JobAssignment{
			JobId:   "job-1",
			RunId:   "job-1",
			LeaseId: "lease-current",
		},
		&pb.DispatchComponentResponse{
			InvocationId: "job-1",
			Success:      true,
			LeaseId:      "lease-stale",
		},
		nil,
	)
	if err == nil || !strings.Contains(err.Error(), "stale lease") {
		t.Fatalf("expected stale lease error, got %v", err)
	}
}

func TestExecutePolledJobRejectsForgedMetadataLeaseBeforeHandler(t *testing.T) {
	worker := NewWorker("svc",
		WithWorkerID("worker-pull"),
		WithProjectID("proj-1"),
	)
	var handlerCalls atomic.Uint32
	if err := RegisterFunction(worker, "side_effect", func(_ *Context, _ map[string]string) (map[string]string, error) {
		handlerCalls.Add(1)
		return map[string]string{"ok": "true"}, nil
	}); err != nil {
		t.Fatal(err)
	}

	err := worker.executePolledJob(
		context.Background(),
		nil,
		newPullSession("session-1", nil),
		"session-1",
		defaultClaimTimeoutMS,
		&pb.JobAssignment{
			JobId:         "run-forged-lease",
			RunId:         "run-forged-lease",
			ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
			ComponentName: "side_effect",
			InputData:     []byte(`{}`),
			Metadata:      map[string]string{"lease_id": "forged-lease"},
		},
		nil,
	)
	if err == nil || !strings.Contains(err.Error(), "no typed lease_id") {
		t.Fatalf("expected typed lease validation error, got %v", err)
	}
	if handlerCalls.Load() != 0 {
		t.Fatalf("handler executed %d times for invalid assignment", handlerCalls.Load())
	}
}

func TestCompletePolledJobHasBoundedDeadline(t *testing.T) {
	server := &testEngine{
		completed:    make(chan *pb.CompleteJobRequest, 1),
		completeWait: true,
	}
	client := newTestEngineClient(t, server)
	worker := NewWorker("svc", WithWorkerID("worker-pull"), WithProjectID("proj-1"))

	err := worker.completePolledJobWithin(
		context.Background(),
		client,
		"session-1",
		&pb.JobAssignment{
			JobId:   "job-timeout",
			RunId:   "job-timeout",
			LeaseId: "lease-1",
		},
		&pb.DispatchComponentResponse{
			InvocationId: "job-timeout",
			Success:      true,
			EventType:    "run.completed",
			LeaseId:      "lease-1",
		},
		20*time.Millisecond,
	)
	if err == nil || !strings.Contains(err.Error(), "DeadlineExceeded") {
		t.Fatalf("expected bounded CompleteJob deadline, got %v", err)
	}
}

func TestCompletePolledJobRetriesTransientFailure(t *testing.T) {
	server := &testEngine{
		completed:    make(chan *pb.CompleteJobRequest, 2),
		completeErrs: []error{errors.New("transient completion failure")},
	}
	client := newTestEngineClient(t, server)
	worker := NewWorker("svc", WithWorkerID("worker-pull"), WithProjectID("proj-1"))
	request := &pb.CompleteJobRequest{JobId: "job-retry", LeaseId: "lease-1"}

	err := worker.completePolledJobRequestWithRetry(context.Background(), client, newPullSession("session-1", nil), request, 20*time.Millisecond, 2, time.Millisecond)
	if err != nil {
		t.Fatalf("retry CompleteJob: %v", err)
	}
	if got := len(server.completed); got != 2 {
		t.Fatalf("CompleteJob attempts = %d, want 2", got)
	}
}

func TestSuspendPolledJobUsesAssignmentScopeAndRetries(t *testing.T) {
	server := &testEngine{
		suspended:   make(chan *pb.SuspendActivationRequest, 2),
		suspendErrs: []error{errors.New("transient suspension failure")},
	}
	client := newTestEngineClient(t, server)
	worker := NewWorker("svc", WithWorkerID("worker-pull"), WithProjectID("project-owned"))
	job := &pb.JobAssignment{
		JobId:   "run-owned",
		RunId:   "run-owned",
		LeaseId: "lease-owned",
	}
	suspension := &pb.WorkerSuspension{
		ActivationId:     "activation-1",
		Attempt:          2,
		FenceToken:       []byte("fence-2"),
		TimerKey:         "sleep:retry",
		ReadyAtMs:        12345,
		DelayMs:          2500,
		InputDigest:      []byte("input"),
		DefinitionDigest: []byte("definition"),
		Continuation:     []byte("continuation"),
	}

	if err := worker.suspendPolledJob(context.Background(), client, job, suspension); err != nil {
		t.Fatalf("suspend pull job: %v", err)
	}
	if got := len(server.suspended); got != 2 {
		t.Fatalf("SuspendActivation attempts = %d, want 2", got)
	}
	request := <-server.suspended
	if request.GetProjectId() != "project-owned" || request.GetRunId() != "run-owned" {
		t.Fatalf("assignment scope = (%q, %q)", request.GetProjectId(), request.GetRunId())
	}
	if request.GetActivationId() != "activation-1" || request.GetTimerKey() != "sleep:retry" ||
		request.GetDelayMs() != 2500 || string(request.GetFenceToken()) != "fence-2" {
		t.Fatalf("suspension request = %#v", request)
	}
}

func TestEngineEventWriterBatchesAndStreamsEvents(t *testing.T) {
	server := &testEngine{
		batches:  make(chan *pb.AppendBatchRequest, 1),
		streamed: make(chan *pb.EventStreamMessage, 1),
	}
	writer := newEngineEventWriter(newTestEngineClient(t, server))

	err := writer.WriteEvents(context.Background(), []journalEvent{{
		RunID:     "run-1",
		EventType: "workflow.state.changed",
		Data:      []byte(`{"ok":true}`),
		Metadata:  map[string]string{"project_id": "proj-1"},
	}})
	if err != nil {
		t.Fatalf("write events: %v", err)
	}
	batch := <-server.batches
	if len(batch.GetRecords()) != 1 ||
		batch.GetRecords()[0].GetProjectId() != "proj-1" ||
		batch.GetRecords()[0].GetEventType() != "workflow.state.changed" {
		t.Fatalf("append batch: %#v", batch.GetRecords())
	}

	err = writer.StreamEvents(context.Background(), []streamEvent{{
		RunID:     "run-1",
		EventType: EventTypeOutputDelta,
		Data:      []byte(`{"delta":"hi"}`),
		Metadata:  map[string]string{"project_id": "proj-1", "worker_id": "worker-1"},
	}})
	if err != nil {
		t.Fatalf("stream events: %v", err)
	}
	streamed := <-server.streamed
	if err := writer.FlushEvents(context.Background()); err != nil {
		t.Fatalf("flush events: %v", err)
	}
	if streamed.GetRunId() != "run-1" ||
		streamed.GetEventType() != EventTypeOutputDelta ||
		streamed.GetProjectId() != "proj-1" ||
		streamed.GetWorkerId() != "worker-1" {
		t.Fatalf("streamed event: %#v", streamed)
	}
}

func TestEngineEventWriterQueuesSendsWhileFlushAwaitsAck(t *testing.T) {
	ackBlock := make(chan struct{})
	server := &testEngine{
		streamed:       make(chan *pb.EventStreamMessage, 2),
		streamClosed:   make(chan int64, 2),
		streamAckBlock: ackBlock,
	}
	writer := newEngineEventWriter(newTestEngineClient(t, server))
	event := func(runID string) streamEvent {
		return streamEvent{
			RunID:     runID,
			EventType: EventTypeOutputDelta,
			Data:      []byte(`{"delta":"hi"}`),
			Metadata:  map[string]string{"project_id": "proj-1", "worker_id": "worker-1"},
		}
	}

	if err := writer.StreamEvents(context.Background(), []streamEvent{event("run-1")}); err != nil {
		t.Fatalf("queue first stream event: %v", err)
	}
	<-server.streamed

	flushDone := make(chan error, 1)
	go func() {
		flushDone <- writer.FlushEvents(context.Background())
	}()
	<-server.streamClosed

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := writer.StreamEvents(ctx, []streamEvent{event("run-2")}); err != nil {
		t.Fatalf("queue while flush awaits acknowledgement: %v", err)
	}

	close(ackBlock)
	if err := <-flushDone; err != nil {
		t.Fatalf("flush first stream: %v", err)
	}
	streamed := <-server.streamed
	if streamed.GetRunId() != "run-2" {
		t.Fatalf("queued run ID = %q, want run-2", streamed.GetRunId())
	}
	if err := writer.FlushEvents(context.Background()); err != nil {
		t.Fatalf("flush second stream: %v", err)
	}
}

func TestEngineEventWriterAppendBatchRejectsMultiRunBeforeRPC(t *testing.T) {
	server := &testEngine{batches: make(chan *pb.AppendBatchRequest, 1)}
	writer := newEngineEventWriter(newTestEngineClient(t, server))

	err := writer.WriteEvents(context.Background(), []journalEvent{
		{
			RunID:     "run-a",
			EventType: "step.started",
			Metadata:  map[string]string{"project_id": "proj-1"},
		},
		{
			RunID:     "run-b",
			EventType: "step.completed",
			Metadata:  map[string]string{"project_id": "proj-1"},
		},
	})

	if err == nil || !strings.Contains(err.Error(), "must share one run_id") {
		t.Fatalf("expected same-run preflight error, got %v", err)
	}
	select {
	case request := <-server.batches:
		t.Fatalf("AppendBatch called after preflight rejection: %#v", request)
	default:
	}
}

func TestValidateAppendBatchResponse(t *testing.T) {
	tests := []struct {
		name string
		resp *pb.AppendBatchResponse
		ok   bool
	}{
		{
			name: "all appended",
			resp: &pb.AppendBatchResponse{Offsets: []uint64{4, 5}, WrittenCount: 2},
			ok:   true,
		},
		{
			name: "all idempotent duplicates",
			resp: &pb.AppendBatchResponse{Offsets: []uint64{4, 5}, WrittenCount: 0},
			ok:   true,
		},
		{
			name: "mixed idempotent outcome",
			resp: &pb.AppendBatchResponse{Offsets: []uint64{4, 5}, WrittenCount: 1},
			ok:   true,
		},
		{
			name: "short offsets",
			resp: &pb.AppendBatchResponse{Offsets: []uint64{4}, WrittenCount: 1},
		},
		{
			name: "long offsets",
			resp: &pb.AppendBatchResponse{Offsets: []uint64{4, 5, 6}, WrittenCount: 2},
		},
		{
			name: "negative written count",
			resp: &pb.AppendBatchResponse{Offsets: []uint64{4, 5}, WrittenCount: -1},
		},
		{
			name: "excess written count",
			resp: &pb.AppendBatchResponse{Offsets: []uint64{4, 5}, WrittenCount: 3},
		},
		{name: "nil response"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateAppendBatchResponse(test.resp, 2)
			if test.ok && err != nil {
				t.Fatalf("unexpected validation error: %v", err)
			}
			if !test.ok && err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func newTestEngineListener(t *testing.T, server pb.EngineServiceServer) *bufconn.Listener {
	t.Helper()

	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	pb.RegisterEngineServiceServer(grpcServer, server)
	serveErr := make(chan error, 1)
	go func() {
		if err := grpcServer.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			serveErr <- err
		}
	}()
	t.Cleanup(func() {
		grpcServer.Stop()
		if err := listener.Close(); err != nil {
			t.Errorf("close listener: %v", err)
		}
		select {
		case err := <-serveErr:
			t.Errorf("serve fake engine: %v", err)
		default:
		}
	})
	return listener
}

func collectAppendTypes(t *testing.T, ch <-chan *pb.AppendRequest, count int) []string {
	t.Helper()

	out := make([]string, 0, count)
	for len(out) < count {
		select {
		case req := <-ch:
			out = append(out, req.GetRecord().GetEventType())
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for append %d", len(out)+1)
		}
	}
	return out
}

func newTestEngineClient(t *testing.T, server pb.EngineServiceServer) pb.EngineServiceClient {
	t.Helper()

	listener := newTestEngineListener(t, server)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(testBufconnDialer(listener)),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial fake engine: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close client: %v", err)
		}
	})
	return pb.NewEngineServiceClient(conn)
}

func TestWorkerRunPullBundlesLifecycleRecordsWhenNegotiated(t *testing.T) {
	server := &testEngine{
		job: &pb.JobAssignment{
			JobId:         "run-bundle",
			RunId:         "run-bundle",
			ComponentType: pb.ComponentType_COMPONENT_TYPE_FUNCTION,
			ComponentName: "greet",
			InputData:     []byte(`{"name":"Ada"}`),
			Metadata:      map[string]string{"request_id": "req-bundle"},
			Attempt:       1,
			LeaseId:       "lease-bundle",
		},
		protocolCaps: []string{pullCompletionLifecycleV1Capability},
		registered:   make(chan *pb.RegisterWorkerSessionRequest, 1),
		completed:    make(chan *pb.CompleteJobRequest, 1),
		appends:      make(chan *pb.AppendRequest, 4),
		capacity:     make(chan *pb.ReportWorkerCapacityRequest, 2),
	}
	listener := newTestEngineListener(t, server)
	worker := NewWorker("svc",
		WithWorkerID("worker-bundle"),
		WithProjectID("proj-1"),
		WithDeploymentID("dep-1"),
		WithWorkerMode(WorkerModePull),
		WithMaxConcurrency(1),
		WithCoordinatorEndpoint("http://bufnet"),
		withGRPCDialOptions(grpc.WithContextDialer(testBufconnDialer(listener))),
	)
	if err := RegisterFunction(worker, "greet", func(_ *Context, in dispatchGreetInput) (dispatchGreetOutput, error) {
		return dispatchGreetOutput{Message: "hello " + in.Name}, nil
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()

	registration := <-server.registered
	if !stringSliceContains(registration.GetSupportedProtocolCapabilities(), pullCompletionLifecycleV1Capability) {
		t.Fatalf("registration must advertise the lifecycle capability: %#v", registration.GetSupportedProtocolCapabilities())
	}
	completion := <-server.completed
	cancel()

	var got []string
	for _, record := range completion.GetLifecycleRecords() {
		if record.GetRunId() != "run-bundle" || record.GetProjectId() != "proj-1" {
			t.Fatalf("lifecycle record targets %s/%s", record.GetProjectId(), record.GetRunId())
		}
		got = append(got, record.GetEventType())
	}
	want := []string{"run.started", "function.started", "function.completed"}
	if len(got) != len(want) {
		t.Fatalf("lifecycle records = %#v, want %#v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("lifecycle records = %#v, want %#v", got, want)
		}
	}
	select {
	case appended := <-server.appends:
		t.Fatalf("lifecycle event %q was appended separately", appended.GetRecord().GetEventType())
	default:
	}

	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("worker run: %v", err)
	}
}

func TestLifecycleFoldHoldsEventsUntilFlushedOrEnded(t *testing.T) {
	writer := &recordingEventWriter{}
	worker := NewWorker("svc", WithProjectID("proj-1"))
	worker.eventWriter = writer
	event := func(runID, eventType string) journalEvent {
		return journalEvent{RunID: runID, EventType: eventType, Metadata: map[string]string{"project_id": "proj-1"}}
	}

	worker.beginLifecycleFold("run-fold")
	if err := worker.writeEvent(context.Background(), event("run-fold", "run.started")); err != nil {
		t.Fatal(err)
	}
	if err := worker.writeEvents(context.Background(), []journalEvent{
		event("run-fold", "function.started"),
		event("run-other", "run.started"),
	}); err != nil {
		t.Fatal(err)
	}
	writer.assertTypes(t, "run.started")
	if writer.Events()[0].RunID != "run-other" {
		t.Fatalf("unfolded run must pass through: %#v", writer.Events())
	}

	// A durable write for the folded run flushes what is held so far and
	// keeps the fold open for later events.
	if err := worker.flushLifecycleFold(context.Background(), "run-fold"); err != nil {
		t.Fatal(err)
	}
	writer.assertTypes(t, "run.started", "run.started", "function.started")
	if err := worker.writeEvent(context.Background(), event("run-fold", "function.completed")); err != nil {
		t.Fatal(err)
	}
	held := worker.endLifecycleFold("run-fold")
	if len(held) != 1 || held[0].EventType != "function.completed" {
		t.Fatalf("held after flush = %#v", held)
	}
	if worker.endLifecycleFold("run-fold") != nil {
		t.Fatal("a closed fold must not be returned twice")
	}
	if err := worker.writeEvent(context.Background(), event("run-fold", "late.event")); err != nil {
		t.Fatal(err)
	}
	writer.assertTypes(t, "run.started", "run.started", "function.started", "late.event")

	records, ok := lifecycleRecordsFromEvents(held)
	if !ok || len(records) != 1 || records[0].GetEventType() != "function.completed" {
		t.Fatalf("records = %#v ok=%v", records, ok)
	}
	tooMany := make([]journalEvent, pullLifecycleMaxRecords+1)
	for i := range tooMany {
		tooMany[i] = event("run-fold", "log.emitted")
	}
	if _, ok := lifecycleRecordsFromEvents(tooMany); ok {
		t.Fatal("record cap must reject the bundle")
	}
	big := event("run-fold", "function.completed")
	big.Data = make([]byte, pullLifecycleMaxBytes+1)
	if _, ok := lifecycleRecordsFromEvents([]journalEvent{big}); ok {
		t.Fatal("byte cap must reject the bundle")
	}
}
