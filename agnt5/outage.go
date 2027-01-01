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
	// again while the runtime can't be reached. It is long enough for a restart
	// and for most changes of a partition's leader. A pull lease lasts 60
	// seconds by default and up to half of it can be used up when it is next
	// renewed, so this ends before a lease that can't be renewed does. A
	// shorter lease ends the call earlier, through its context.
	activationRetryFor = 25 * time.Second
	// minActivationSends is how often a call goes at least, because one send
	// that hangs can use up all of activationRetryFor.
	minActivationSends = 6
	// maxResendBase is the longest wait between two sends, before up to half
	// more or less.
	maxResendBase = 1500 * time.Millisecond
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
		if err == nil || !isRetryableActivationRPCError(err) || !waitToSendAgain(ctx, sends) {
			return response, err
		}
	}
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

// sendEventsUntilRecorded is for the events ahead of a step write: they go again
// for as long as the write would, which its context limits. The runtime gives
// events no identity, so a batch whose answer was lost after it was recorded is
// recorded twice. Losing it, or ending the attempt over it, would be worse.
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
