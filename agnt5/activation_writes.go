package agnt5

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// activationWritesV1Capability lets a worker record an ordinary step with one
// WriteActivations call after the step runs, instead of BeginActivation before
// it and CompleteActivation after. It is always optional.
const activationWritesV1Capability = "activation_writes_v1"

// activationsRecordedMetadata is set on a job assignment when the run had no
// activation at all when it was assigned. The worker holding the lease is the
// only writer, so every step it has not written itself has nothing recorded.
const (
	activationsRecordedMetadata = "activations_recorded"
	activationsRecordedNone     = "none"
)

// envActivationWrites set to "classic" stops advertising the capability, so
// every step uses BeginActivation and CompleteActivation.
const envActivationWrites = "AGNT5_ACTIVATION_WRITES"

// lateStartedAfter is how long a step runs before its start is recorded on its
// own, so a long step shows as running while it runs.
var lateStartedAfter = time.Second

const (
	// maxActivationWritesPerCall bounds one WriteActivations call.
	maxActivationWritesPerCall = 256
	activationWriteCallTimeout = 30 * time.Second
)

// errActivationWritesUnsupported means the runtime does not serve
// WriteActivations; the step is recorded with the classic calls instead.
var errActivationWritesUnsupported = errors.New("agnt5: runtime does not serve WriteActivations")

func activationWritesAdvertised() bool {
	return !strings.EqualFold(strings.TrimSpace(os.Getenv(envActivationWrites)), "classic")
}

// activationWriteTarget is the run, and the authority over it, one write is for.
type activationWriteTarget struct {
	ProjectID       string
	RunID           string
	WorkerSessionID string
	RunAuthority    []byte
	LeaseAuthority  []byte
}

// stepWriteRecorder records steps with WriteActivations.
type stepWriteRecorder interface {
	WriteActivation(context.Context, activationWriteTarget, *pb.ActivationWrite) (*pb.ActivationWriteResult, error)
	activationWritesAvailable() bool
}

// activationWriteBatcher sends the worker's step writes. Writes from every run
// the worker is executing wait in one queue; one call is in flight at a time
// and carries everything queued when it starts, so concurrent runs share a
// call and a run's writes reach the runtime in the order they were made.
type activationWriteBatcher struct {
	client      pb.EngineServiceClient
	unsupported atomic.Bool

	mu      sync.Mutex
	pending []*queuedActivationWrite
	sending bool
}

type queuedActivationWrite struct {
	target activationWriteTarget
	write  *pb.ActivationWrite
	done   chan activationWriteAnswer
}

type activationWriteAnswer struct {
	result *pb.ActivationWriteResult
	err    error
}

func (b *activationWriteBatcher) available() bool {
	return b != nil && b.client != nil && !b.unsupported.Load()
}

// submit queues one write and waits for its result. A resend passes the same
// write again, so the runtime sees the same bytes.
func (b *activationWriteBatcher) submit(ctx context.Context, target activationWriteTarget, write *pb.ActivationWrite) (*pb.ActivationWriteResult, error) {
	if !b.available() {
		return nil, errActivationWritesUnsupported
	}
	queued := &queuedActivationWrite{target: target, write: write, done: make(chan activationWriteAnswer, 1)}
	b.mu.Lock()
	b.pending = append(b.pending, queued)
	start := !b.sending
	b.sending = true
	b.mu.Unlock()
	if start {
		go b.drain()
	}
	select {
	case answer := <-queued.done:
		return answer.result, answer.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (b *activationWriteBatcher) drain() {
	for {
		b.mu.Lock()
		count := min(len(b.pending), maxActivationWritesPerCall)
		if count == 0 {
			b.sending = false
			b.mu.Unlock()
			return
		}
		batch := b.pending[:count:count]
		b.pending = append([]*queuedActivationWrite(nil), b.pending[count:]...)
		b.mu.Unlock()
		b.send(batch)
	}
}

func (b *activationWriteBatcher) send(batch []*queuedActivationWrite) {
	for _, group := range groupWritesBySession(batch) {
		request, slots := buildWriteActivationsRequest(group)
		ctx, cancel := context.WithTimeout(context.Background(), activationWriteCallTimeout)
		response, err := b.client.WriteActivations(ctx, request)
		cancel()
		if err != nil {
			if status.Code(err) == codes.Unimplemented {
				b.unsupported.Store(true)
				err = errActivationWritesUnsupported
			}
			for _, run := range slots {
				for _, queued := range run {
					queued.done <- activationWriteAnswer{err: err}
				}
			}
			continue
		}
		for index, run := range slots {
			var results []*pb.ActivationWriteResult
			if index < len(response.GetRuns()) && response.GetRuns()[index].GetRunId() == request.GetRuns()[index].GetRunId() {
				results = response.GetRuns()[index].GetWrites()
			}
			for position, queued := range run {
				result := &pb.ActivationWriteResult{
					Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_RETRY,
					Message: "the runtime answered fewer writes than were sent",
				}
				if position < len(results) {
					result = results[position]
				}
				if result.GetOutcome() == pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_UNSUPPORTED {
					b.unsupported.Store(true)
				}
				queued.done <- activationWriteAnswer{result: result}
			}
		}
	}
}

// groupWritesBySession splits a batch by worker session, keeping order.
func groupWritesBySession(batch []*queuedActivationWrite) [][]*queuedActivationWrite {
	var groups [][]*queuedActivationWrite
	index := map[string]int{}
	for _, queued := range batch {
		position, ok := index[queued.target.WorkerSessionID]
		if !ok {
			position = len(groups)
			index[queued.target.WorkerSessionID] = position
			groups = append(groups, nil)
		}
		groups[position] = append(groups[position], queued)
	}
	return groups
}

// buildWriteActivationsRequest puts one session's writes into runs, in the
// order each run first appears and with each run's writes in queue order. The
// slots name the queued write behind every write in the request.
func buildWriteActivationsRequest(group []*queuedActivationWrite) (*pb.WriteActivationsRequest, [][]*queuedActivationWrite) {
	request := &pb.WriteActivationsRequest{}
	var slots [][]*queuedActivationWrite
	index := map[string]int{}
	for _, queued := range group {
		target := queued.target
		request.WorkerSessionId = target.WorkerSessionID
		key := target.ProjectID + "\x00" + target.RunID + "\x00" + string(target.RunAuthority) + "\x00" + string(target.LeaseAuthority)
		position, ok := index[key]
		if !ok {
			position = len(request.Runs)
			index[key] = position
			request.Runs = append(request.Runs, &pb.RunActivationWrites{
				ProjectId:      target.ProjectID,
				RunId:          target.RunID,
				RunAuthority:   cloneBytes(target.RunAuthority),
				LeaseAuthority: cloneBytes(target.LeaseAuthority),
			})
			slots = append(slots, nil)
		}
		request.Runs[position].Writes = append(request.Runs[position].Writes, queued.write)
		slots[position] = append(slots[position], queued)
	}
	return request, slots
}

// recordStepWrite sends one write until the runtime decides it: a write it
// could not decide yet (RETRY), or did not try because an earlier write of the
// run failed (NOT_ATTEMPTED), goes again unchanged.
func recordStepWrite(ctx context.Context, recorder stepWriteRecorder, target activationWriteTarget, write *pb.ActivationWrite) (*pb.ActivationWriteResult, error) {
	for attempt := 0; ; attempt++ {
		result, err := recorder.WriteActivation(ctx, target, write)
		if err == nil {
			switch result.GetOutcome() {
			case pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_RETRY,
				pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_NOT_ATTEMPTED:
			case pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_UNSUPPORTED:
				return nil, errActivationWritesUnsupported
			default:
				return result, nil
			}
		} else if errors.Is(err, errActivationWritesUnsupported) {
			return nil, err
		} else if ctx.Err() != nil {
			return nil, err
		} else if !isRetryableActivationRPCError(err) {
			return nil, activationRPCError("WriteActivations", err)
		}
		if attempt+1 >= activationRPCAttempts || !waitActivationRPCRetry(ctx, attempt) {
			if err != nil {
				return nil, activationRPCError("WriteActivations", err)
			}
			return nil, newActivationError(
				ActivationErrorUnknownOutcome,
				"runtime did not record the step write: "+result.GetMessage(),
				result.GetActivationId(),
				write.GetAttempt(),
				nil,
			)
		}
	}
}

// activationWriteRefusal turns a REFUSED write into the error the classic
// call would have returned.
func activationWriteRefusal(result *pb.ActivationWriteResult) error {
	detail := result.GetError()
	code := ActivationErrorUnknownOutcome
	message := result.GetMessage()
	if detail != nil {
		code = activationErrorCodeFromProto(detail.GetCode())
		if detail.GetMessage() != "" {
			message = detail.GetMessage()
		}
	}
	if message == "" {
		message = "runtime refused the step write"
	}
	return newActivationError(code, message, result.GetActivationId(), result.GetAttempt(), nil)
}

// stepWriteRecorder returns the recorder for this invocation's steps, or nil
// when they use the classic calls: the session did not negotiate step writes,
// the run had activations when it was assigned, or an earlier answer said the
// worker no longer knows what the run has recorded.
func (c *Context) stepWriteRecorder() stepWriteRecorder {
	if c == nil || c.shared == nil || c.Metadata(activationWritesV1Capability) != "true" || c.shared.activationWritesStopped() {
		return nil
	}
	recorder, ok := c.activationWriter.(stepWriteRecorder)
	if !ok || !recorder.activationWritesAvailable() {
		return nil
	}
	return recorder
}

// activationWriteState is an invocation's step-write bookkeeping.
type activationWriteState struct {
	mu       sync.Mutex
	stopped  bool
	retrying map[string]uint32
	// claimed is the attempt this invocation last ran each step as under a
	// write, so a second call with the same identity doesn't run the body
	// again: without a begin, nothing else stops it.
	claimed map[string]*stepWriteClaim
}

type stepWriteClaim struct {
	attempt uint32
	running bool
}

func (s *contextShared) activationWritesStopped() bool {
	s.writes.mu.Lock()
	defer s.writes.mu.Unlock()
	return s.writes.stopped
}

func (s *contextShared) stopActivationWrites() {
	s.writes.mu.Lock()
	defer s.writes.mu.Unlock()
	s.writes.stopped = true
}

// claimWriteAttempt claims the attempt a write of the step records: 1, or one
// past an attempt the runtime left ready to retry. It refuses when this
// invocation already ran that attempt, or is running it, as a step with the
// same identity; running says which.
func (s *contextShared) claimWriteAttempt(activationID string) (attempt uint32, claimed, running bool) {
	s.writes.mu.Lock()
	defer s.writes.mu.Unlock()
	attempt = s.writes.retrying[activationID] + 1
	if claim := s.writes.claimed[activationID]; claim != nil && claim.attempt >= attempt {
		return claim.attempt, false, claim.running
	}
	if s.writes.claimed == nil {
		s.writes.claimed = make(map[string]*stepWriteClaim)
	}
	s.writes.claimed[activationID] = &stepWriteClaim{attempt: attempt, running: true}
	return attempt, true, false
}

// finishWriteAttempt marks a claimed attempt done, however it ended.
func (s *contextShared) finishWriteAttempt(activationID string) {
	s.writes.mu.Lock()
	defer s.writes.mu.Unlock()
	if claim := s.writes.claimed[activationID]; claim != nil {
		claim.running = false
	}
}

func (s *contextShared) recordWriteRetry(activationID string, attempt uint32) {
	s.writes.mu.Lock()
	defer s.writes.mu.Unlock()
	if s.writes.retrying == nil {
		s.writes.retrying = make(map[string]uint32)
	}
	s.writes.retrying[activationID] = attempt
}
