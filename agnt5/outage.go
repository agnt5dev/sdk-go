package agnt5

import (
	"context"
	"math/rand/v2"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// activationRetryFor is how long a step's start, result or pause is sent
	// again while the runtime can't be reached. A change of a partition's leader
	// takes 20 to 25 seconds, sometimes a little more, so this leaves room for a
	// slow one. It can outlast the run's lease, which is 60 seconds by default and
	// may be half used up when the outage begins. A lease that can't be renewed
	// ends the call when it runs out, through the call's context, and then
	// nothing is reported about the run.
	activationRetryFor = 45 * time.Second
	// minActivationSends is how often a call goes at least, because one send
	// that hangs can use up all of activationRetryFor.
	minActivationSends = 6
	// maxResendBase is the longest wait between two sends, before up to half
	// more or less.
	maxResendBase = 1500 * time.Millisecond
	// completeJobFor is how long a finished job's result waits for the runtime
	// to take it. A lease renews for as long as the worker asks, so a result the
	// runtime can never take would otherwise keep its slot for good.
	completeJobFor = 300 * time.Second
	// maxCompleteJobRefusals is how often a result is refused, for a reason that
	// may pass, before it is dropped.
	maxCompleteJobRefusals = 3
)

// resendDelay is how long to wait after the given number of sends. The jitter
// keeps the runs that failed together from all coming back at the same moment.
func resendDelay(sends int) time.Duration {
	base := min(time.Duration(max(sends, 1))*100*time.Millisecond, maxResendBase)
	return base/2 + rand.N(base)
}

type activationRetryKey struct{}

// withActivationRetry starts the time in which one durable call may go again,
// so what is sent ahead of the call and the call itself share it.
func withActivationRetry(ctx context.Context) context.Context {
	if _, started := ctx.Value(activationRetryKey{}).(time.Time); started {
		return ctx
	}
	return context.WithValue(ctx, activationRetryKey{}, time.Now().Add(activationRetryFor))
}

// waitToSendAgain waits before the next send. It is false once the time for
// the call is over or its context ended. The last send goes right at the end
// of that time, so an outage that is no longer than it is always survived.
func waitToSendAgain(ctx context.Context, sends int) bool {
	delay := resendDelay(sends)
	if giveUpAt, ok := ctx.Value(activationRetryKey{}).(time.Time); ok {
		left := time.Until(giveUpAt)
		if left > 0 {
			delay = min(delay, left)
		} else if sends >= minActivationSends {
			return false
		}
	}
	return sleepContext(ctx, delay) == nil
}

// callThroughOutage sends one activation call until the runtime answers it,
// for activationRetryFor and at least minActivationSends times, and only while
// ctx lasts: it ends with the run's lease. Use it only for a call that the
// runtime answers the same way when it comes twice, because the answer to a
// send can be lost after the runtime recorded it:
//
//   - A begin finds the step active under the same session and lease, and
//     answers the attempt and fence it gave out first.
//   - A completion or failure finds the same settlement and answers its first
//     receipt.
//   - A suspension finds the same timer and keeps its first deadline.
//   - A lookup by step key only reads.
//
// A checkpoint and an event are not on this list: each that arrives is
// recorded.
func callThroughOutage[R any](ctx context.Context, call func(context.Context) (R, error)) (R, error) {
	ctx = withActivationRetry(ctx)
	for sends := 1; ; sends++ {
		response, err := call(ctx)
		if err == nil || !isRetryableActivationRPCError(err) && !isSealedSegment(err) && !isLeaseRecordSettling(err) || !waitToSendAgain(ctx, sends) {
			return response, err
		}
	}
}

// isSealedSegment reports whether the runtime refused a call because the
// partition's journal is closed to writes, as it is for a moment while the
// partition changes leader. FAILED_PRECONDITION is otherwise a decision, so
// only the runtime's whole, untyped answer counts.
//
// It doesn't prove that nothing was recorded: the runtime tries a write several
// times before it answers, and an earlier try may have got through. So it is
// only for calls that may come twice, and not for events.
func isSealedSegment(err error) bool {
	grpcStatus, ok := status.FromError(err)
	return ok && grpcStatus.Code() == codes.FailedPrecondition &&
		grpcStatus.Message() == "segment sealed" && len(grpcStatus.Proto().GetDetails()) == 0
}

// isLeaseRecordSettling reports whether the runtime couldn't take a step's
// result yet, because the run's latest lease renewal still waits for its
// replicas, as just after a partition changed leader. The runtime reads the
// lease before it writes the result, and a repeat is harmless anyway. INTERNAL
// is otherwise final, so only the runtime's whole, untyped answer counts.
func isLeaseRecordSettling(err error) bool {
	grpcStatus, ok := status.FromError(err)
	return ok && grpcStatus.Code() == codes.Internal &&
		grpcStatus.Message() == "storage error: lease authority has an uncommitted journal transition" &&
		len(grpcStatus.Proto().GetDetails()) == 0
}

// eventRetry says what to do with a batch of events that wasn't confirmed.
type eventRetry struct {
	// repeatable says whether the batch may go again, now or later.
	repeatable func(context.Context, error) bool
	// wait waits before the next send, and is false when there is none.
	wait func(ctx context.Context, sends int) bool
	// timeout, when set, bounds one send.
	timeout time.Duration
}

// The runtime records every event that arrives, so ahead of a classic call a
// batch whose answer was lost doesn't go again. These go again only when nothing can have arrived.
var (
	sendEventsOnce = eventRetry{
		repeatable: func(_ context.Context, err error) bool { return neverReachedJournal(err) },
		wait:       func(context.Context, int) bool { return false },
	}
	sendEventsThroughOutage = eventRetry{
		repeatable: func(_ context.Context, err error) bool { return neverReachedJournal(err) },
		wait:       waitToSendAgain,
	}
)

// sendEventsUntilRecorded is for the events ahead of a step write or of a job's
// result: they go again for as long as what follows them would, which its
// context limits. The runtime gives events no identity, so a batch whose answer
// was lost after it was recorded is recorded twice. Losing it, or ending the
// attempt over it, would be worse.
var sendEventsUntilRecorded = eventRetry{
	repeatable: func(ctx context.Context, err error) bool {
		return ctx.Err() != nil || isRetryableActivationRPCError(err)
	},
	wait:    waitToSendAgain,
	timeout: activationWriteCallTimeout,
}

// neverReachedJournal reports whether err proves that a request recorded
// nothing: no connection was made to send it on, or the partition's leader
// refused it before it wrote. Anything else may have been recorded.
func neverReachedJournal(err error) bool {
	grpcStatus, ok := status.FromError(err)
	if !ok {
		return false
	}
	message := strings.ToLower(grpcStatus.Message())
	if strings.Contains(message, quorumUnavailableBeforeWrite) {
		return true
	}
	// A proxy that tried more than once reports only its last try.
	if grpcStatus.Code() != codes.Unavailable || strings.Contains(message, "retried and the latest") {
		return false
	}
	for _, fragment := range []string{
		"error while dialing",
		"error reading server preface",
		"name resolver error",
		"error trying to connect",
		"tcp connect error",
		"no healthy upstream",
		"reset reason: connection failure",
		"reset reason: remote connection failure",
		"reset reason: local connection failure",
		"reset reason: connection timeout",
	} {
		if strings.Contains(message, fragment) {
			return true
		}
	}
	return false
}

// isFinalCompletionRefusal reports whether the runtime decided against a job's
// result, so that sending it again can't help: the request is invalid, the lease
// is no longer this worker's, or the run has another outcome.
func isFinalCompletionRefusal(err error) bool {
	if strings.Contains(err.Error(), "lease fence mismatch") {
		return true
	}
	switch status.Code(err) {
	case codes.InvalidArgument, codes.AlreadyExists:
		return true
	case codes.FailedPrecondition:
		return !isCompletionOutage(err)
	}
	return false
}

// isCompletionSessionRefusal reports whether a job's result was refused because
// of the worker session it came under.
func isCompletionSessionRefusal(err error) bool {
	// The worker's route leaves a session when the node it registered on stops.
	// The runtime says so before it looks at who holds the lease, so under a new
	// session the result either arrives or is refused for good.
	return isExpiredSessionRefusal(err) || isSessionRegistrationRejection(err) &&
		strings.Contains(err.Error(), "worker session does not own this project/deployment lease")
}

// isCompletionOutage reports whether the runtime couldn't take a job's result,
// rather than refused it. It may have recorded the result all the same.
func isCompletionOutage(err error) bool {
	grpcStatus, ok := status.FromError(err)
	// Without a status, the runtime answered but didn't acknowledge the result.
	if !ok || isRetryableActivationRPCError(err) {
		return true
	}
	message := strings.ToLower(grpcStatus.Message())
	for _, fragment := range []string{
		// A segment is sealed while its partition changes leader.
		"segment sealed",
		// A connection that broke, as gRPC and proxies put it under other codes.
		"upstream connect error",
		"disconnect/reset before headers",
		"connection termination",
		"connection refused",
		"broken pipe",
		"stream terminated by rst_stream",
		"server closed the stream without sending trailers",
		"timeout expired",
	} {
		if strings.Contains(message, fragment) {
			return true
		}
	}
	return false
}
