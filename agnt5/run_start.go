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

// envRunStartedOnReceipt turns the start off ("disabled"). "enabled" turned it
// on for trials before the capability had a name; it can't force it on a
// runtime that doesn't offer it.
const envRunStartedOnReceipt = "AGNT5_RUN_STARTED_ON_RECEIPT"

const (
	runStartAttemptTimeout = 5 * time.Second
	runStartBackoff        = 50 * time.Millisecond
	runStartBackoffMax     = time.Second
)

type runStartMode int

const (
	runStartNegotiated runStartMode = iota
	runStartEnabled
	runStartDisabled
)

func runStartModeFromEnv() runStartMode {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(envRunStartedOnReceipt))) {
	case "enabled":
		return runStartEnabled
	case "disabled":
		return runStartDisabled
	default:
		return runStartNegotiated
	}
}

func runStartAdvertised(mode runStartMode, capability string) []string {
	if capability == "" || mode == runStartDisabled {
		return nil
	}
	return []string{capability}
}

// runStartCommits decides whether jobs under a session commit their start.
// Once the capability has a name, only its negotiation counts, so an older
// runtime always gets the lifecycle it knows. Until then the switch decides.
func runStartCommits(mode runStartMode, capability string, runtimeSupported []string) bool {
	if mode == runStartDisabled {
		return false
	}
	if capability == "" {
		return mode == runStartEnabled
	}
	return stringSliceContains(runtimeSupported, capability)
}

// runStartOutcome is what became of a start.
type runStartOutcome int

const (
	// runStartDropped: the run is not for this worker to execute, or not any
	// more.
	runStartDropped runStartOutcome = iota
	runStartCommitted
	// runStartUnsupported: the runtime doesn't take this record, and never
	// said it would. The run goes on as it does without this, with its start
	// in the usual batch.
	runStartUnsupported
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
	// negotiated is whether the runtime said it takes these starts.
	negotiated bool
	// stopping reports whether the worker is shutting down. The wait's context
	// ends for that, and also when the run is cancelled or its lease is lost.
	stopping func() bool
}

// commitRunStart appends the run's run.started and waits for the runtime to
// commit it. Every try sends the same record apart from the session it is sent
// under: a runtime that takes a lease's first start and ignores later ones
// makes it safe to send again after an answer that never came. A dropped job
// is logged here, once.
func (w *Worker) commitRunStart(ctx context.Context, client pb.EngineServiceClient, invocation Invocation, wait runStartWait) runStartOutcome {
	event := w.runStartedEvent(invocation, w.invocationMetadata(invocation), runCorrelationIDFromRunID(invocation.RunID), time.Now().UnixNano())
	record, err := recordFromJournalEvent(event)
	if err != nil {
		// The usual batch fails the same way and reports it.
		return runStartUnsupported
	}
	outcome, reason, lastErr := sendRunStart(ctx, client, record, wait)
	// The answer can arrive together with a cancel or a stop.
	switch {
	case wait.stopping != nil && wait.stopping():
		outcome, reason = runStartDropped, runStartReasonStopping
	case ctx.Err() != nil:
		outcome, reason = runStartDropped, runStartReasonRevoked
	}
	if outcome == runStartDropped {
		slog.Warn("agnt5: dropping a job without running it: its run.started was not committed",
			"run_id", invocation.RunID, "lease_id", invocation.LeaseID, "attempt", invocation.Attempt,
			"reason", reason, "last_error", lastErr)
	} else {
		wait.lease.started()
	}
	return outcome
}

func sendRunStart(ctx context.Context, client pb.EngineServiceClient, record *pb.Record, wait runStartWait) (outcome runStartOutcome, reason string, lastErr error) {
	backoff := runStartBackoff
	sendingSession := wait.grantedSession
	retriedNewSession := false
	warned := false
	for {
		remaining := time.Until(wait.lease.endsAt())
		if remaining <= 0 {
			return runStartDropped, runStartReasonLeaseEnded, lastErr
		}
		if ctx.Err() != nil {
			return runStartDropped, runStartReasonRevoked, lastErr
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
			return runStartDropped, runStartReasonRevoked, lastErr
		}
		lastErr = err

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
		default:
			if wait.negotiated {
				return runStartDropped, runStartReasonNotAccepted, lastErr
			}
			slog.Warn("agnt5: the runtime does not take run.started on receipt; starting the run without it", "run_id", record.GetRunId(), "error", err)
			return runStartUnsupported, "", nil
		}
		// Once per job. The last error is in the line that says it was dropped.
		if !warned {
			warned = true
			slog.Warn("agnt5: run.started was not committed; retrying", "run_id", record.GetRunId(), "error", lastErr)
		}
		// Spread out, because every run on the partition is waiting for the
		// same leader.
		pause := time.Duration(float64(backoff) * (1 - rand.Float64()*0.2))
		_ = sleepContext(ctx, min(pause, max(time.Until(wait.lease.endsAt()), 0)))
		backoff = nextBackoff(backoff, runStartBackoffMax)
	}
}

// runStartedData encodes run.started, which carries the run's input. By default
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
// outcome.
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
	switch status.Code(err) {
	case codes.FailedPrecondition, codes.Unimplemented, codes.InvalidArgument, codes.OutOfRange:
		return isRetryableActivationRPCError(err)
	case codes.PermissionDenied:
		return false
	default:
		return true
	}
}
