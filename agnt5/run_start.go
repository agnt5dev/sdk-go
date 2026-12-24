package agnt5

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"os"
	"strings"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// runStartedOnReceiptCapability names the worker committing run.started for
// each assignment before user code runs, so a runtime that negotiated it can
// expect the start soon after the grant. The protocol hasn't settled on a name
// yet, so nothing is advertised. Naming it here is all it takes to offer it
// and to commit only for sessions that negotiated it.
const runStartedOnReceiptCapability = ""

// envRunStartedOnReceipt turns the start on ("enabled") for tests and trials
// while the capability has no name, and off ("disabled") once it has one.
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

// runStartOutcome is what the runtime made of a start.
type runStartOutcome int

const (
	// runStartNotOurs: the lease isn't this worker's any more, or ran out
	// while the runtime couldn't answer. The run is someone else's to execute.
	runStartNotOurs runStartOutcome = iota
	runStartCommitted
	// runStartUnsupported: the runtime doesn't take this record. The run goes
	// on as it does without this, with its start in the usual batch.
	runStartUnsupported
)

func pullLeaseEnds(job *pb.JobAssignment, fallbackLeaseTimeoutMS int64) time.Time {
	if job.GetLeaseExpiresAtMs() > 0 {
		return time.UnixMilli(job.GetLeaseExpiresAtMs())
	}
	if fallbackLeaseTimeoutMS <= 0 {
		fallbackLeaseTimeoutMS = defaultClaimTimeoutMS
	}
	return time.Now().Add(time.Duration(fallbackLeaseTimeoutMS) * time.Millisecond)
}

// commitRunStart appends the run's run.started and waits for the runtime to
// commit it. The same record goes out on every try: the runtime takes one
// start per lease, so sending it again after an answer that never came changes
// nothing. leaseEnds is the end of the lease the job came with; a worker that
// can't commit by then leaves the run to its next lease, even if it could keep
// renewing this one. ctx ends when the lease is lost or the run is cancelled.
func (w *Worker) commitRunStart(ctx context.Context, client pb.EngineServiceClient, session *pullSession, invocation Invocation, leaseEnds time.Time) runStartOutcome {
	event := w.runStartedEvent(invocation, w.invocationMetadata(invocation), runCorrelationIDFromRunID(invocation.RunID), time.Now().UnixNano())
	record, err := recordFromJournalEvent(event)
	if err != nil {
		// The usual batch fails the same way and reports it.
		return runStartUnsupported
	}
	// Stops the tries and the pauses between them at the lease's end.
	ctx, cancel := context.WithDeadline(ctx, leaseEnds)
	defer cancel()
	backoff := runStartBackoff
	retriedNewSession := false
	for ctx.Err() == nil {
		// The session can be replaced between two tries.
		sentSession := session.current()
		record.Metadata["worker_session_id"] = sentSession
		err := appendRunStart(ctx, client, record)
		if ctx.Err() != nil {
			return runStartNotOurs
		}
		if err == nil {
			return runStartCommitted
		}
		if isExpiredSessionRefusal(err) {
			// Go again at once under a new session, but only once: a runtime
			// that refuses that one too must not be asked for sessions
			// without a pause.
			if session.refresh(ctx, sentSession) == nil && !retriedNewSession {
				retriedNewSession = true
				continue
			}
		} else if !isRetryableRunStartRefusal(err) {
			if status.Code(err) != codes.FailedPrecondition {
				slog.Warn("agnt5: the runtime does not take run.started on receipt; starting the run without it", "run_id", record.GetRunId(), "error", err)
				return runStartUnsupported
			}
			// The runtime reports a replaced session as a lost lease. The
			// worker's newer session still holds this lease, so ask once more
			// under it before letting the run go.
			if retriedNewSession || session.current() == sentSession {
				return runStartNotOurs
			}
			retriedNewSession = true
			continue
		}
		slog.Warn("agnt5: run.started was not committed; retrying", "run_id", record.GetRunId(), "error", err)
		// Spread out, because every run on the partition is waiting for the
		// same leader.
		if sleepContext(ctx, time.Duration(float64(backoff)*(1-rand.Float64()*0.2))) != nil {
			return runStartNotOurs
		}
		backoff = nextBackoff(backoff, runStartBackoffMax)
	}
	return runStartNotOurs
}

func appendRunStart(ctx context.Context, client pb.EngineServiceClient, record *pb.Record) error {
	ctx, cancel := context.WithTimeout(ctx, runStartAttemptTimeout)
	defer cancel()
	response, err := client.AppendBatch(ctx, &pb.AppendBatchRequest{Records: []*pb.Record{record}})
	if err != nil {
		return err
	}
	return validateAppendBatchResponse(response, 1)
}

// isRetryableRunStartRefusal is false for the answers another try can't
// change: the lease is gone, or the runtime doesn't take the record.
func isRetryableRunStartRefusal(err error) bool {
	switch status.Code(err) {
	case codes.FailedPrecondition, codes.Unimplemented, codes.InvalidArgument, codes.OutOfRange:
		return isRetryableActivationRPCError(err)
	default:
		return true
	}
}
