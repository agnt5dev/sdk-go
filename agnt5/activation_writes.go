package agnt5

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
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
const lateStartedAfter = time.Second

// lateBeginTimer starts the wait before a running step's start is recorded on
// its own. Tests replace it with a clock they fire themselves.
var lateBeginTimer = func() (<-chan time.Time, func() bool) {
	timer := time.NewTimer(lateStartedAfter)
	return timer.C, timer.Stop
}

const (
	// A call carries at most this many writes and this many encoded bytes,
	// which keeps it well under the runtime's message limit. A write bigger
	// than the byte cap goes in a call of its own.
	maxActivationWritesPerCall     = 256
	maxActivationWriteBytesPerCall = 1 << 20
	// maxActivationWriteCallsInFlight bounds the calls a worker has open at
	// once. A run is in at most one of them, so a slow partition owner holds
	// up only its own runs; past the bound, ready writes wait and go together.
	maxActivationWriteCallsInFlight = 8
	activationWriteCallTimeout      = 30 * time.Second
	// maxActivationWriteSends is how many calls may carry one write before it
	// ends UNKNOWN_OUTCOME, the bound the Rust core uses. A call refused as
	// too big decided nothing and doesn't count.
	maxActivationWriteSends = 20
)

// errActivationWritesUnsupported means the runtime does not serve
// WriteActivations; the step is recorded with the classic calls instead.
var errActivationWritesUnsupported = errors.New("agnt5: runtime does not serve WriteActivations")

// stepWritesUnsupportedError is what a write gets when the runtime turned
// out not to take step writes. An earlier send of the same write that got no
// answer may still have been recorded, so the classic begin that follows
// decides whether the body's result can be used.
type stepWritesUnsupportedError struct {
	mayHaveLanded bool
}

func (e *stepWritesUnsupportedError) Error() string {
	if e.mayHaveLanded {
		return errActivationWritesUnsupported.Error() + "; an earlier send of this write may have been written"
	}
	return errActivationWritesUnsupported.Error()
}

func (e *stepWritesUnsupportedError) Is(target error) bool {
	return target == errActivationWritesUnsupported
}

func activationWritesAdvertised() bool {
	return !strings.EqualFold(strings.TrimSpace(os.Getenv(envActivationWrites)), "classic")
}

// activationWritesLog is where step-write log lines go. Tests swap the
// writer to read them.
var activationWritesLog = struct {
	sync.Mutex
	out io.Writer
}{out: os.Stderr}

func logActivationWrites(level, format string, args ...any) {
	activationWritesLog.Lock()
	defer activationWritesLog.Unlock()
	fmt.Fprintf(activationWritesLog.out, "["+level+"] agnt5 "+format+"\n", args...)
}

func warnActivationWrites(format string, args ...any) { logActivationWrites("WARN", format, args...) }

func infoActivationWrites(format string, args ...any) { logActivationWrites("INFO", format, args...) }

// activationWriteTarget is the run, and the authority over it, one write is for.
type activationWriteTarget struct {
	ProjectID       string
	RunID           string
	WorkerSessionID string
	RunAuthority    []byte
	LeaseAuthority  []byte
}

func (t activationWriteTarget) key() string {
	return strings.Join([]string{t.WorkerSessionID, t.ProjectID, t.RunID, string(t.RunAuthority), string(t.LeaseAuthority)}, "\x00")
}

// stepWriteRecorder records steps with WriteActivations. WriteActivation
// returns only a decided result: WRITTEN, REPLAYED, DECIDED or REFUSED. A
// runtime that does not take the write is an error matching
// errActivationWritesUnsupported, and a write still undecided once its
// resends run out is an UNKNOWN_OUTCOME ActivationError.
type stepWriteRecorder interface {
	WriteActivation(context.Context, activationWriteTarget, *pb.ActivationWrite) (*pb.ActivationWriteResult, error)
	// queueActivationWrite queues the write behind the run's earlier ones and
	// returns at once; the wait it returns gives what WriteActivation would.
	queueActivationWrite(context.Context, activationWriteTarget, *pb.ActivationWrite) activationWriteWait
	activationWritesAvailable() bool
}

// activationWriteWait waits for a queued write's decided result.
type activationWriteWait func() (*pb.ActivationWriteResult, error)

// activationWriteFailed is the wait for a write that was never queued.
func activationWriteFailed(err error) activationWriteWait {
	return func() (*pb.ActivationWriteResult, error) { return nil, err }
}

// activationWriteBatcher sends the worker's step writes. Each run has its own
// queue and is in at most one call at a time, so a run's writes reach the
// runtime in the order they were made, and a write that must go again goes
// ahead of the run's later ones. Several calls can be open at once, each
// carrying the queued writes of every run not already in one.
type activationWriteBatcher struct {
	client pb.EngineServiceClient

	// off is set once the runtime shows it doesn't take step writes, and
	// cleared when a new session offers them again.
	off       atomic.Bool
	offMu     sync.Mutex
	offReason string

	// maxCalls and resendDelay default to maxActivationWriteCallsInFlight and
	// activationWriteResendDelay; tests narrow them.
	maxCalls    int
	resendDelay func(sends int) time.Duration

	mu    sync.Mutex
	runs  map[string]*runWriteQueue
	ready []*runWriteQueue
	calls int
}

// runWriteQueue holds one run's writes that have not gone yet.
type runWriteQueue struct {
	key    string
	target activationWriteTarget
	queued []*queuedActivationWrite
	// sending: the run is in a call. waiting: writes of the run that went
	// unanswered wait out the resend delay. ready: the run is in the
	// batcher's ready list.
	sending bool
	waiting bool
	ready   bool
}

type queuedActivationWrite struct {
	ctx    context.Context
	target activationWriteTarget
	write  *pb.ActivationWrite
	size   int
	done   chan activationWriteAnswer

	// sends counts the calls that carried the write. mayHaveLanded is set
	// once one of them ended without an answer for it: RETRY, an unavailable
	// runtime or a timeout. lastCause is why the latest send didn't decide it.
	sends         int
	mayHaveLanded bool
	lastCause     string
	lastErr       error

	// The current call's answer, or again when the write goes once more.
	answer activationWriteAnswer
	again  bool
}

type activationWriteAnswer struct {
	result *pb.ActivationWriteResult
	err    error
}

// runWriteBatch is one run's share of a call.
type runWriteBatch struct {
	run    *runWriteQueue
	writes []*queuedActivationWrite
}

func (b *activationWriteBatcher) available() bool {
	return b != nil && b.client != nil && !b.off.Load()
}

// turnOff stops step writes for the worker after the runtime showed it
// doesn't take them, and says so once.
func (b *activationWriteBatcher) turnOff(trigger, message string, target activationWriteTarget) {
	b.offMu.Lock()
	defer b.offMu.Unlock()
	if b.off.Load() {
		return
	}
	b.offReason = fmt.Sprintf("%s for run %s: %s", trigger, target.RunID, message)
	b.off.Store(true)
	warnActivationWrites("step writes are off for worker session %s after %s; steps use BeginActivation and CompleteActivation until the worker session registers again", target.WorkerSessionID, b.offReason)
}

// reset turns step writes back on for a new session that offers them.
func (b *activationWriteBatcher) reset() {
	if b == nil {
		return
	}
	b.offMu.Lock()
	defer b.offMu.Unlock()
	b.off.Store(false)
	b.offReason = ""
}

// whyOff says what turned step writes off, or "" while they are on.
func (b *activationWriteBatcher) whyOff() string {
	b.offMu.Lock()
	defer b.offMu.Unlock()
	return b.offReason
}

// activationWriteResendDelay is how long a run waits before writes that went
// unanswered go again. The jitter keeps the runs of a partition that moved
// from all coming back at the same moment.
func activationWriteResendDelay(sends int) time.Duration {
	base := time.Duration(max(sends, 1)) * 100 * time.Millisecond
	return base/2 + rand.N(base)
}

// submit queues one write and waits for its decided result. A write that
// goes again carries the same bytes, so a send that landed answers REPLAYED.
func (b *activationWriteBatcher) submit(ctx context.Context, target activationWriteTarget, write *pb.ActivationWrite) (*pb.ActivationWriteResult, error) {
	return b.queue(ctx, target, write)()
}

// queue puts one write at the tail of its run's queue and returns the wait
// for its decided result. The write's place in the run's order is fixed once
// queue returns.
func (b *activationWriteBatcher) queue(ctx context.Context, target activationWriteTarget, write *pb.ActivationWrite) activationWriteWait {
	if !b.available() {
		return activationWriteFailed(&stepWritesUnsupportedError{})
	}
	queued := &queuedActivationWrite{
		ctx:    ctx,
		target: target,
		write:  write,
		size:   proto.Size(write),
		done:   make(chan activationWriteAnswer, 1),
	}
	b.mu.Lock()
	run := b.runLocked(target)
	run.queued = append(run.queued, queued)
	b.readyLocked(run)
	b.dispatchLocked()
	b.mu.Unlock()
	return func() (*pb.ActivationWriteResult, error) {
		select {
		case answer := <-queued.done:
			return answer.result, answer.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (b *activationWriteBatcher) runLocked(target activationWriteTarget) *runWriteQueue {
	key := target.key()
	if b.runs == nil {
		b.runs = make(map[string]*runWriteQueue)
	}
	run := b.runs[key]
	if run == nil {
		run = &runWriteQueue{key: key, target: target}
		b.runs[key] = run
	}
	return run
}

// readyLocked puts a run with writes to send, and no call or resend delay
// holding it, in the ready list, and forgets a run with nothing left.
func (b *activationWriteBatcher) readyLocked(run *runWriteQueue) {
	if run.sending || run.waiting || run.ready {
		return
	}
	if len(run.queued) == 0 {
		if b.runs[run.key] == run {
			delete(b.runs, run.key)
		}
		return
	}
	run.ready = true
	b.ready = append(b.ready, run)
}

// dispatchLocked opens calls while ready runs wait and the bound allows.
func (b *activationWriteBatcher) dispatchLocked() {
	limit := b.maxCalls
	if limit <= 0 {
		limit = maxActivationWriteCallsInFlight
	}
	for b.calls < limit && len(b.ready) > 0 {
		call := b.takeCallLocked()
		if len(call) == 0 {
			continue
		}
		b.calls++
		go b.send(call)
	}
}

// takeCallLocked takes the next call's writes: ready runs of one worker
// session, in the order they became ready, each run's writes from the head of
// its queue, within the call's count and byte caps.
func (b *activationWriteBatcher) takeCallLocked() []*runWriteBatch {
	session := b.ready[0].target.WorkerSessionID
	var call []*runWriteBatch
	var left []*runWriteQueue
	count, bytes, full := 0, 0, false
	for _, run := range b.ready {
		if full || run.target.WorkerSessionID != session {
			left = append(left, run)
			continue
		}
		var taken []*queuedActivationWrite
		for len(run.queued) > 0 {
			next := run.queued[0]
			if err := next.ctx.Err(); err != nil {
				// Its step stopped waiting for it, so it need not go.
				run.queued = run.queued[1:]
				next.done <- activationWriteAnswer{err: err}
				continue
			}
			if count > 0 && (count >= maxActivationWritesPerCall || bytes+next.size > maxActivationWriteBytesPerCall) {
				full = true
				break
			}
			run.queued = run.queued[1:]
			taken = append(taken, next)
			count++
			bytes += next.size
			if count >= maxActivationWritesPerCall || bytes >= maxActivationWriteBytesPerCall {
				full = true
				break
			}
		}
		run.ready = false
		if len(taken) > 0 {
			run.sending = true
			call = append(call, &runWriteBatch{run: run, writes: taken})
			continue
		}
		if len(run.queued) > 0 {
			run.ready = true
			left = append(left, run)
			continue
		}
		b.readyLocked(run)
	}
	b.ready = left
	return call
}

// send makes one call, answers what it decided, and queues what goes again
// at the head of its run, behind the resend delay.
func (b *activationWriteBatcher) send(call []*runWriteBatch) {
	b.exchange(call)
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, batch := range call {
		run := batch.run
		run.sending = false
		var again []*queuedActivationWrite
		sends := 0
		for _, queued := range batch.writes {
			if !queued.again {
				queued.done <- queued.answer
				continue
			}
			queued.again = false
			if queued.sends >= maxActivationWriteSends {
				queued.done <- queued.unknownOutcome()
				continue
			}
			again = append(again, queued)
			sends = max(sends, queued.sends)
		}
		if len(again) == 0 {
			b.readyLocked(run)
			continue
		}
		run.queued = append(again, run.queued...)
		if sends == 0 {
			// Held back from a call that was split, never sent: no delay.
			b.readyLocked(run)
			continue
		}
		run.waiting = true
		delay := b.resendDelay
		if delay == nil {
			delay = activationWriteResendDelay
		}
		time.AfterFunc(delay(sends), func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			run.waiting = false
			b.readyLocked(run)
			b.dispatchLocked()
		})
	}
	b.calls--
	b.dispatchLocked()
}

// exchange sends one call and sets each write's answer, or marks it to go
// again. It runs outside the lock: the writes belong to this call until send
// takes them back.
func (b *activationWriteBatcher) exchange(call []*runWriteBatch) {
	request := buildWriteActivationsRequest(call)
	ctx, cancel := context.WithTimeout(context.Background(), activationWriteCallTimeout)
	response, err := b.client.WriteActivations(ctx, request)
	cancel()
	total := 0
	for _, batch := range call {
		total += len(batch.writes)
		for _, queued := range batch.writes {
			queued.answer = activationWriteAnswer{}
		}
	}
	code := status.Code(err)
	if err != nil && total > 1 && (code == codes.OutOfRange || code == codes.ResourceExhausted) {
		// The call was refused as too big before anything in it was decided,
		// so nothing was written: send it again in halves.
		b.exchangeHalves(call)
		return
	}
	for _, batch := range call {
		for _, queued := range batch.writes {
			queued.sends++
		}
	}
	if err != nil {
		switch {
		case code == codes.Unimplemented:
			b.turnOff("UNIMPLEMENTED", status.Convert(err).Message(), call[0].run.target)
			for _, batch := range call {
				for _, queued := range batch.writes {
					queued.answer = activationWriteAnswer{err: &stepWritesUnsupportedError{mayHaveLanded: queued.mayHaveLanded}}
				}
			}
		case isRetryableActivationRPCError(err):
			// The call's context is the batcher's own, so CANCELLED here is
			// the runtime's. A write whose step was cancelled is dropped from
			// the queue before the next call.
			for _, batch := range call {
				for _, queued := range batch.writes {
					queued.again = true
					queued.mayHaveLanded = true
					queued.lastCause = err.Error()
					queued.lastErr = err
				}
			}
		default:
			for _, batch := range call {
				for _, queued := range batch.writes {
					queued.answer = activationWriteAnswer{err: activationRPCError(context.Background(), "WriteActivations", err)}
				}
			}
		}
		return
	}
	for index, batch := range call {
		var results []*pb.ActivationWriteResult
		if index < len(response.GetRuns()) && response.GetRuns()[index].GetRunId() == batch.run.target.RunID {
			results = response.GetRuns()[index].GetWrites()
		}
		for position, queued := range batch.writes {
			if position >= len(results) {
				// No answer says nothing about the write: it may have landed.
				queued.again = true
				queued.mayHaveLanded = true
				queued.lastCause = "the runtime answered fewer writes than were sent"
				queued.lastErr = nil
				continue
			}
			result := results[position]
			switch result.GetOutcome() {
			case pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_RETRY:
				queued.again = true
				queued.mayHaveLanded = true
				queued.lastCause = "RETRY: " + result.GetMessage()
				queued.lastErr = nil
			case pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_NOT_ATTEMPTED:
				// Not tried because an earlier write of the run was not
				// taken; on its own it can be.
				queued.again = true
				queued.lastCause = "NOT_ATTEMPTED: " + result.GetMessage()
				queued.lastErr = nil
			case pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_UNSUPPORTED:
				b.turnOff("UNSUPPORTED", result.GetMessage(), batch.run.target)
				queued.answer = activationWriteAnswer{err: &stepWritesUnsupportedError{mayHaveLanded: queued.mayHaveLanded}}
			default:
				queued.answer = activationWriteAnswer{result: result}
			}
		}
	}
}

// exchangeHalves sends a call the runtime found too big as two smaller ones.
// Runs split between calls. A single run's writes split in order, and its
// second half goes only after the first was taken, as the runtime would not
// have tried them past a write it didn't take.
func (b *activationWriteBatcher) exchangeHalves(call []*runWriteBatch) {
	if len(call) > 1 {
		half := len(call) / 2
		b.exchange(call[:half])
		b.exchange(call[half:])
		return
	}
	batch := call[0]
	half := len(batch.writes) / 2
	b.exchange([]*runWriteBatch{{run: batch.run, writes: batch.writes[:half]}})
	for _, queued := range batch.writes[:half] {
		outcome := queued.answer.result.GetOutcome()
		if queued.again || queued.answer.err != nil ||
			(outcome != pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_WRITTEN && outcome != pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_REPLAYED) {
			for _, held := range batch.writes[half:] {
				held.again = true
			}
			return
		}
	}
	b.exchange([]*runWriteBatch{{run: batch.run, writes: batch.writes[half:]}})
}

// unknownOutcome is the answer for a write still undecided after every send.
func (q *queuedActivationWrite) unknownOutcome() activationWriteAnswer {
	begin := q.write.GetBegin()
	message := fmt.Sprintf("step write for run %s, step %q was not decided after %d sends; last: %s",
		q.target.RunID, begin.GetStableKey(), q.sends, q.lastCause)
	if q.mayHaveLanded {
		message += "; it may have been written"
	}
	id := activationID(q.target.ProjectID, q.target.RunID, begin.GetParentActivationId(), begin.GetKind(), begin.GetStableKey())
	return activationWriteAnswer{err: newActivationError(ActivationErrorUnknownOutcome, message, id, q.write.GetAttempt(), q.lastErr)}
}

// buildWriteActivationsRequest puts one session's runs into a request, in
// call order, each with its writes in queue order.
func buildWriteActivationsRequest(call []*runWriteBatch) *pb.WriteActivationsRequest {
	request := &pb.WriteActivationsRequest{}
	for _, batch := range call {
		target := batch.run.target
		request.WorkerSessionId = target.WorkerSessionID
		run := &pb.RunActivationWrites{
			ProjectId:      target.ProjectID,
			RunId:          target.RunID,
			RunAuthority:   cloneBytes(target.RunAuthority),
			LeaseAuthority: cloneBytes(target.LeaseAuthority),
		}
		for _, queued := range batch.writes {
			run.Writes = append(run.Writes, queued.write)
		}
		request.Runs = append(request.Runs, run)
	}
	return request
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
	// unstarted holds the steps running under a write, by activation ID, so a
	// child begun inside one can record the step's start first.
	unstarted map[string]*writtenStep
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

func (s *contextShared) trackUnstartedStep(step *writtenStep) {
	s.writes.mu.Lock()
	defer s.writes.mu.Unlock()
	if s.writes.unstarted == nil {
		s.writes.unstarted = make(map[string]*writtenStep)
	}
	s.writes.unstarted[step.activationID] = step
}

func (s *contextShared) untrackUnstartedStep(step *writtenStep) {
	s.writes.mu.Lock()
	defer s.writes.mu.Unlock()
	if s.writes.unstarted[step.activationID] == step {
		delete(s.writes.unstarted, step.activationID)
	}
}

// recordStartOf makes sure that the runtime knows a step has started, before a
// child begins under it or a question inside it pauses the run. A step running
// under a write has no started record until its late begin, so the late begin
// goes now and is waited for. Any other activation needs nothing.
func (s *contextShared) recordStartOf(ctx *Context, activationID string) error {
	if s == nil || activationID == "" {
		return nil
	}
	s.writes.mu.Lock()
	step := s.writes.unstarted[activationID]
	s.writes.mu.Unlock()
	if step == nil {
		return nil
	}
	return step.recordStartNow(ctx)
}

// confirmStartOf records a step's start and fails unless the step now runs under
// it. A child can go on without that, as its own begin gets the runtime's answer.
// A question can't: nothing after it would show that the step hadn't started.
func (s *contextShared) confirmStartOf(ctx *Context, activationID string) error {
	if err := s.recordStartOf(ctx, activationID); err != nil {
		return err
	}
	s.writes.mu.Lock()
	step := s.writes.unstarted[activationID]
	s.writes.mu.Unlock()
	if step == nil || step.started != nil || step.admittedBegin() != nil {
		return nil
	}
	return newActivationError(ActivationErrorContended, "the runtime didn't start the step that asks a question", activationID, step.attempt, nil)
}

// settleStartOf makes startRecorded certain, before a pause that ends the attempt:
// a start that is being recorded is waited for, and one that isn't is dropped.
func (s *contextShared) settleStartOf(activationID string) {
	s.writes.mu.Lock()
	step := s.writes.unstarted[activationID]
	s.writes.mu.Unlock()
	if step != nil {
		step.finish()
	}
}

// startRecorded reports whether the runtime is known to have a step's start.
func (s *contextShared) startRecorded(activationID string) bool {
	s.writes.mu.Lock()
	step := s.writes.unstarted[activationID]
	s.writes.mu.Unlock()
	if step == nil {
		return true
	}
	select {
	case <-step.done:
	default:
		return false
	}
	if step.started != nil {
		return true
	}
	// Held during a begin, which hasn't recorded anything until it is answered.
	if !step.beginMu.TryLock() {
		return false
	}
	defer step.beginMu.Unlock()
	return step.admitted != nil
}

// writtenStep is a step running under a write, before its outcome is written.
// A step still running after lateStartedAfter has its start recorded on its
// own (the late begin), so it shows as running; its outcome is written after
// that write is answered, keeping the run's writes in order.
type writtenStep struct {
	ctx          *Context
	recorder     stepWriteRecorder
	target       activationWriteTarget
	begin        *pb.BeginActivationRequest
	activationID string
	attempt      uint32
	startedAt    time.Time

	now      chan struct{}
	nowOnce  sync.Once
	stop     chan struct{}
	stopOnce sync.Once
	done     chan struct{}

	// decidedOnce keeps a step that is DECIDED more than once, its late
	// begin and then its outcome, to one log line.
	decidedOnce sync.Once

	// Set by the late begin before done closes. started is its receipt when
	// it recorded the step as started under this attempt: the step is then
	// active under that fence.
	started    *pb.ActivationWriteResult
	lateResult *pb.ActivationWriteResult
	lateErr    error

	// admitted is the classic begin taken for a child when the late begin
	// recorded nothing; the step then settles under its fence. begun is set
	// once a classic begin answered, so a begin that failed is tried again
	// by the next child.
	beginMu  sync.Mutex
	begun    bool
	admitted *pb.BeginActivationResponse
}

func startWrittenStep(ctx *Context, recorder stepWriteRecorder, begin *pb.BeginActivationRequest, activationID string, attempt uint32) *writtenStep {
	step := &writtenStep{
		ctx:      ctx,
		recorder: recorder,
		target: activationWriteTarget{
			ProjectID:       begin.GetProjectId(),
			RunID:           begin.GetRunId(),
			WorkerSessionID: begin.GetWorkerSessionId(),
			RunAuthority:    cloneBytes(begin.GetRunAuthority()),
			LeaseAuthority:  cloneBytes(begin.GetLeaseAuthority()),
		},
		begin:        begin,
		activationID: activationID,
		attempt:      attempt,
		startedAt:    time.Now(),
		now:          make(chan struct{}),
		stop:         make(chan struct{}),
		done:         make(chan struct{}),
	}
	go step.lateBegin()
	return step
}

func (s *writtenStep) lateBegin() {
	defer close(s.done)
	fire, stopTimer := lateBeginTimer()
	defer stopTimer()
	select {
	case <-fire:
	case <-s.now:
	case <-s.stop:
		return
	case <-s.ctx.Done():
		return
	}
	s.lateResult, s.lateErr = s.recorder.WriteActivation(s.ctx, s.target, &pb.ActivationWrite{
		Begin:       s.begin,
		Attempt:     s.attempt,
		StartedAtMs: s.startedAt.UnixMilli(),
	})
	result := s.lateResult
	if s.lateErr != nil {
		return
	}
	switch result.GetOutcome() {
	case pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_WRITTEN,
		pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_REPLAYED:
		if len(result.GetFenceToken()) > 0 && result.GetAttempt() == s.attempt {
			s.started = result
		}
	case pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_DECIDED:
		// Steps begun from here, even inside this body, use the classic calls.
		s.decided(result.GetDecision())
	}
}

// decided handles a DECIDED answer for the step: the run has a recorded state
// for it the worker didn't know, so the worker no longer knows what the run
// has recorded and the invocation's steps go back to the classic calls.
func (s *writtenStep) decided(decision *pb.BeginActivationResponse) {
	s.ctx.shared.stopActivationWrites()
	s.decidedOnce.Do(func() {
		infoActivationWrites("step write for run %s, step %q, attempt %d was DECIDED (%s, attempt %d); the run's steps on this worker use BeginActivation and CompleteActivation from here",
			s.target.RunID, s.begin.GetStableKey(), s.attempt, decision.GetOutcome(), decision.GetAttempt())
	})
}

// finish ends the late begin once the body has returned, or panicked: it is
// dropped if it hasn't gone, or its answer is waited for, since the outcome
// follows it. It may be called more than once.
func (s *writtenStep) finish() {
	s.stopOnce.Do(func() { close(s.stop) })
	<-s.done
}

// recordStartNow records the step as started and waits for it. When the late
// begin records nothing (the runtime doesn't take writes, has a state for the
// step, refuses it, or can't be reached), the step is begun with the classic
// call instead, and the begin's receipt is kept for its outcome.
func (s *writtenStep) recordStartNow(ctx *Context) error {
	s.nowOnce.Do(func() { close(s.now) })
	select {
	case <-s.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	if s.started != nil {
		return nil
	}
	s.beginMu.Lock()
	defer s.beginMu.Unlock()
	if s.begun {
		return nil
	}
	if errors.Is(s.lateErr, errActivationWritesUnsupported) {
		ctx.shared.stopActivationWrites()
	}
	begin, err := ctx.activationWriter.BeginActivation(ctx, s.begin)
	if err != nil {
		return err
	}
	s.begun = true
	if begin.GetOutcome() == pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE &&
		begin.GetActivationId() == s.activationID && begin.GetAttempt() > 0 && len(begin.GetFenceToken()) > 0 {
		s.admitted = begin
	}
	// Any other answer means the step has a recorded state; the child's
	// begin and the step's own write get the runtime's decision.
	return nil
}

// admittedBegin is the classic begin taken for a child, if any.
func (s *writtenStep) admittedBegin() *pb.BeginActivationResponse {
	s.beginMu.Lock()
	defer s.beginMu.Unlock()
	return s.admitted
}
