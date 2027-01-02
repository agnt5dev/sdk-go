package agnt5

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// runStartedOnReceiptCapability names the worker committing run.started for
// each assignment before user code runs, so a runtime that negotiated it can
// expect the start soon after the grant. Optional: a runtime without it gets
// the start in the usual batch.
const runStartedOnReceiptCapability = "run_started_on_receipt_v1"

// envRunStartedOnReceipt turns the start off ("disabled"). Nothing forces it on
// a runtime that doesn't offer it.
const envRunStartedOnReceipt = "AGNT5_RUN_STARTED_ON_RECEIPT"

const (
	runStartAttemptTimeout = 5 * time.Second
	runStartBackoff        = 50 * time.Millisecond
	runStartBackoffMax     = time.Second
	// runStartDrainTimeout is how long a job goes on after the worker stops,
	// when its start was under way then. sdk-core drains a pull worker for as
	// long, which leaves time to clean up in a 30 second grace period.
	runStartDrainTimeout = 25 * time.Second
)

// runStartEnabled is whether this process may commit starts.
func runStartEnabled() bool {
	return !strings.EqualFold(strings.TrimSpace(os.Getenv(envRunStartedOnReceipt)), "disabled")
}

// runStartCommits decides whether jobs under a session commit their start. Only
// its negotiation counts, so an older runtime always gets the lifecycle it
// knows.
func runStartCommits(runtimeSupported []string) bool {
	return runStartEnabled() && stringSliceContains(runtimeSupported, runStartedOnReceiptCapability)
}

// runStartOutcome is what became of a start.
type runStartOutcome int

const (
	// runStartDropped: the run is not for this worker to execute, or not any
	// more.
	runStartDropped runStartOutcome = iota
	runStartCommitted
	// runStartRefused: the runtime won't take this record, for its size for
	// example. Every attempt would send the same one, so the run fails with
	// the reason.
	runStartRefused
)

// Why a start was not committed and its job dropped, for the log.
const (
	runStartReasonStopping     = "worker_stopping"
	runStartReasonRevoked      = "cancelled_or_lease_lost"
	runStartReasonLeaseEnded   = "lease_ended"
	runStartReasonLeaseRefused = "lease_refused"
	runStartReasonRunEnded     = "run_already_ended"
	runStartReasonNotPermitted = "not_permitted"
	runStartReasonNotAccepted  = "start_not_accepted"
)

// runStartExtendsLeaseFor is how long a worker keeps extending the lease of a
// run it can't start. After that it lets the lease run down, still trying, so
// the run is free for another worker as soon as this one gives up. The
// protocol has no call that hands a lease back.
const runStartExtendsLeaseFor = time.Minute

var errRunStartLetsLeaseEnd = errors.New("agnt5: run.started is still not committed; letting the lease end")

var errRunStartDrainOver = errors.New("agnt5: the worker stopped")

// outliveStop returns a context for a job whose start is not settled. It goes
// on for runStartDrainTimeout after ctx ends, which is how a worker stops: a
// start that is on the journal by then would cost the run a try without its
// code having run. started is called when the run may execute. If the worker
// isn't stopping by then, the context ends with ctx, as a running job's does.
func outliveStop(ctx context.Context) (job context.Context, started, release func()) {
	job, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	unlink := context.AfterFunc(ctx, func() {
		if sleepContext(job, runStartDrainTimeout) == nil {
			cancel(errRunStartDrainOver)
		}
	})
	started = func() {
		if unlink() {
			unlink = context.AfterFunc(ctx, func() { cancel(context.Cause(ctx)) })
		}
	}
	release = func() {
		unlink()
		cancel(nil)
	}
	return job, started, release
}

// startLease is the lease a start waits under, as the renewals of it see it.
type startLease struct {
	mu   sync.Mutex
	ends time.Time
	// renewsUntil is when renewals stop. Zero once the wait is over.
	renewsUntil time.Time
}

func newStartLease(job *pb.JobAssignment, fallbackLeaseTimeoutMS int64) *startLease {
	now := time.Now()
	lease := &startLease{renewsUntil: now.Add(runStartExtendsLeaseFor)}
	switch {
	case job.GetLeaseExpiresAtMs() > 0:
		lease.ends = time.UnixMilli(job.GetLeaseExpiresAtMs())
	case fallbackLeaseTimeoutMS > 0:
		lease.ends = now.Add(time.Duration(fallbackLeaseTimeoutMS) * time.Millisecond)
	default:
		lease.ends = now.Add(time.Duration(defaultClaimTimeoutMS) * time.Millisecond)
	}
	return lease
}

func (l *startLease) endsAt() time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ends
}

func (l *startLease) mayRenew() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.renewsUntil.IsZero() || time.Now().Before(l.renewsUntil)
}

// started ends the wait: the run is executing, so its lease is renewed for as
// long as it does.
func (l *startLease) started() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.renewsUntil = time.Time{}
}

// startLeaseClient sends a job's lease renewals and keeps its startLease up to
// date.
type startLeaseClient struct {
	pb.EngineServiceClient
	lease *startLease
}

func (c startLeaseClient) RenewJobLease(ctx context.Context, req *pb.RenewJobLeaseRequest, opts ...grpc.CallOption) (*pb.RenewJobLeaseResponse, error) {
	if !c.lease.mayRenew() {
		// The renewal loop asks again, and gives up when the lease ends.
		return nil, errRunStartLetsLeaseEnd
	}
	response, err := c.EngineServiceClient.RenewJobLease(ctx, req, opts...)
	if err == nil && response.GetRenewed() {
		c.lease.mu.Lock()
		c.lease.ends = time.UnixMilli(response.GetLeaseExpiresAtMs())
		c.lease.mu.Unlock()
	}
	return response, err
}

// runStartWait is what a start waits under.
type runStartWait struct {
	session *pullSession
	// grantedSession is the session the lease was granted to. The runtime
	// always takes it, and takes a newer session only once it knows of it.
	grantedSession string
	lease          *startLease
	// stopping is closed when the worker shuts down. That alone doesn't end the
	// wait while the start may be on the journal. The wait's context ends when
	// the run is cancelled, its lease is lost or the worker's drain is over.
	stopping <-chan struct{}
}

func (w runStartWait) isStopping() bool {
	select {
	case <-w.stopping:
		return true
	default:
		return false
	}
}

// runStartEndedReason is why a start's context ended.
func runStartEndedReason(ctx context.Context) string {
	if errors.Is(context.Cause(ctx), errRunStartDrainOver) {
		return runStartReasonStopping
	}
	return runStartReasonRevoked
}

// commitRunStart appends the run's run.started and waits for the runtime to
// commit it. Every try sends the same record apart from the session it is sent
// under: a runtime that takes a lease's first start and ignores later ones
// makes it safe to send again after an answer that never came. A job that
// doesn't start is logged here, once. The error is why a start was refused.
func (w *Worker) commitRunStart(ctx context.Context, client pb.EngineServiceClient, invocation Invocation, wait runStartWait) (runStartOutcome, error) {
	event := w.runStartedEventEncoded(invocation, w.invocationMetadata(invocation), runCorrelationIDFromRunID(invocation.RunID), time.Now().UnixNano(), runStartedData)
	record, err := recordFromJournalEvent(event)
	outcome, reason, lastErr := runStartRefused, "", err
	if err == nil {
		outcome, reason, lastErr = sendRunStart(ctx, client, record, wait)
	}
	// The answer can arrive together with a cancel.
	if ctx.Err() != nil && outcome != runStartDropped {
		outcome, reason = runStartDropped, runStartEndedReason(ctx)
	}
	switch outcome {
	case runStartDropped:
		slog.Warn("agnt5: dropping a job without running it: its run.started was not committed",
			"run_id", invocation.RunID, "lease_id", invocation.LeaseID, "attempt", invocation.Attempt,
			"reason", reason, "last_error", lastErr)
		return outcome, nil
	case runStartRefused:
		slog.Warn("agnt5: failing a run without running it: the runtime refused its run.started",
			"run_id", invocation.RunID, "lease_id", invocation.LeaseID, "attempt", invocation.Attempt,
			"error", lastErr)
	}
	wait.lease.started()
	return outcome, lastErr
}

func sendRunStart(ctx context.Context, client pb.EngineServiceClient, record *pb.Record, wait runStartWait) (outcome runStartOutcome, reason string, lastErr error) {
	backoff := runStartBackoff
	sendingSession := wait.grantedSession
	retriedNewSession := false
	warned := false
	// A try ended without saying whether the start was written.
	mayHaveCommitted := false
	for {
		remaining := time.Until(wait.lease.endsAt())
		if remaining <= 0 {
			return runStartDropped, runStartReasonLeaseEnded, lastErr
		}
		if ctx.Err() != nil {
			return runStartDropped, runStartEndedReason(ctx), lastErr
		}
		if !mayHaveCommitted && wait.isStopping() {
			return runStartDropped, runStartReasonStopping, lastErr
		}
		record.Metadata["worker_session_id"] = sendingSession
		// A lease renewed meanwhile gets another try.
		written, err := appendRunStart(ctx, client, record, min(remaining, runStartAttemptTimeout))
		if err == nil {
			if !written {
				return runStartDropped, runStartReasonRunEnded, lastErr
			}
			return runStartCommitted, "", nil
		}
		if ctx.Err() != nil {
			return runStartDropped, runStartEndedReason(ctx), lastErr
		}
		lastErr = err
		mayHaveCommitted = mayHaveCommitted || !runStartRefusedUnwritten(err)

		sessionRefused := isExpiredSessionRefusal(err)
		switch {
		case isRetryableRunStartError(err):
		// The runtime reports a session it can't use as a lost lease, so only
		// a refusal of the newest session settles it.
		case sessionRefused || status.Code(err) == codes.FailedPrecondition:
			if newest := wait.session.current(); newest != sendingSession {
				sendingSession = newest
				continue
			}
			if !sessionRefused {
				return runStartDropped, runStartReasonLeaseRefused, lastErr
			}
			if !mayHaveCommitted && wait.isStopping() {
				return runStartDropped, runStartReasonStopping, lastErr
			}
			refreshCtx, cancel := context.WithDeadline(ctx, wait.lease.endsAt())
			refreshErr := wait.session.refresh(refreshCtx, sendingSession)
			cancel()
			if refreshErr != nil {
				lastErr = fmt.Errorf("%w; registering a new worker session: %w", err, refreshErr)
				break
			}
			sendingSession = wait.session.current()
			// Go again at once, but only once: a runtime that refuses the new
			// session too must not be asked for sessions without a pause.
			if !retriedNewSession {
				retriedNewSession = true
				continue
			}
		case status.Code(err) == codes.PermissionDenied:
			// Such as a token for another project. It won't pass later either.
			return runStartDropped, runStartReasonNotPermitted, lastErr
		case status.Code(err) == codes.Unimplemented:
			return runStartDropped, runStartReasonNotAccepted, lastErr
		default:
			// The record itself, such as one over the journal's size limit.
			return runStartRefused, "", lastErr
		}
		// Once per job. The last error is in the line that says it was dropped.
		if !warned {
			warned = true
			slog.Warn("agnt5: run.started was not committed; retrying", "run_id", record.GetRunId(), "error", lastErr)
		}
		// Spread out, because every run on the partition is waiting for the
		// same leader.
		pause := time.Duration(float64(backoff) * (1 - rand.Float64()*0.2))
		retry := time.NewTimer(min(pause, max(time.Until(wait.lease.endsAt()), 0)))
		stopping := wait.stopping
		if mayHaveCommitted {
			stopping = nil
		}
		select {
		case <-ctx.Done():
		case <-stopping:
		case <-retry.C:
		}
		retry.Stop()
		backoff = nextBackoff(backoff, runStartBackoffMax)
	}
}

// runStartedData encodes a start that goes on its own. It carries the run's
// input. By default
// encoding/json writes each <, > and & as six bytes, so an input full of HTML
// could make the start larger than the runtime takes.
func runStartedData(fields map[string]any) []byte {
	var data bytes.Buffer
	encoder := json.NewEncoder(&data)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(fields); err != nil {
		return []byte(`{}`)
	}
	// Encode ends with a newline, which json.Marshal doesn't.
	return bytes.TrimSuffix(data.Bytes(), []byte("\n"))
}

// appendRunStart reports false if the runtime answered without writing the
// record, which is how it answers a start for a run that already has its
// outcome. It never means a repeat: a start has no idempotency key, so a
// runtime that offers the capability writes one sent again after a lost answer
// a second time, and ignores it when it works out the run's state.
func appendRunStart(ctx context.Context, client pb.EngineServiceClient, record *pb.Record, timeout time.Duration) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	response, err := client.AppendBatch(ctx, &pb.AppendBatchRequest{Records: []*pb.Record{record}})
	if err != nil {
		return false, err
	}
	if err := validateAppendBatchResponse(response, 1); err != nil {
		return false, err
	}
	return response.GetWrittenCount() > 0, nil
}

// isRetryableRunStartError is true for an error that another try of the same
// record, under the same session, can get past.
func isRetryableRunStartError(err error) bool {
	if isExpiredSessionRefusal(err) {
		return false
	}
	// The partition is changing leader, and the lease is still this worker's.
	if isSealedSegment(err) {
		return true
	}
	switch status.Code(err) {
	case codes.FailedPrecondition, codes.Unimplemented, codes.InvalidArgument, codes.OutOfRange:
		return isRetryableActivationRPCError(err)
	case codes.PermissionDenied:
		return false
	case codes.ResourceExhausted:
		// gRPC uses this code for a message over its size limit too, which no
		// other try gets past. Only the text tells the two apart.
		return !strings.Contains(status.Convert(err).Message(), "larger than max")
	default:
		return true
	}
}

// runStartRefusedUnwritten is true for an error that says the runtime turned
// the record down before writing it. Any other error, a runtime that can't be
// reached included, can follow a write.
func runStartRefusedUnwritten(err error) bool {
	if isExpiredSessionRefusal(err) {
		return true
	}
	if isSealedSegment(err) {
		return false
	}
	switch status.Code(err) {
	case codes.FailedPrecondition, codes.PermissionDenied, codes.Unauthenticated, codes.ResourceExhausted:
		return !isRetryableActivationRPCError(err)
	default:
		return false
	}
}

// refusedRunStartResponse is the result of a run whose start the runtime
// refused. It is final, because each attempt would send the same start.
func refusedRunStartResponse(req *pb.DispatchComponentRequest, refusal error) *pb.DispatchComponentResponse {
	return dispatchResponseFromResult(req, InvocationResult{Metadata: map[string]string{
		"error_code":           "RUN_START_REFUSED",
		"error_type":           "RunStartRefused",
		"workerless_retryable": "false",
	}}, fmt.Errorf("agnt5: the runtime could not save this run's start, so its code did not run: %w", refusal))
}
