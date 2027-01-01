package agnt5

import (
	"context"
	"errors"
	"sync"
	"time"
)

// stepWriteSettleFor is how long a step write, and the events that go ahead of
// it, may stay unsettled before the attempt ends. A partition without a leader
// gets one in about 20 seconds, so this is for an outage.
const stepWriteSettleFor = 300 * time.Second

var (
	// errStepWriteUnsettled is why the context of a step write ends after
	// stepWriteSettleFor.
	errStepWriteUnsettled = errors.New("agnt5: a step write didn't settle in time")
	// errAttemptOver is why a run's context ends when its attempt does.
	errAttemptOver = errors.New("agnt5: this attempt at the run is over")
)

type runAttemptKey struct{}

// runAttempt is one attempt at a run. It can end before the handler returns,
// when nobody knows whether a step was recorded: going on could build on a
// result the run doesn't have, and failing would end a run whose steps are
// saved. Go can't stop the handler's goroutines from outside. Instead, the
// run's context ends, every later step is refused before its function runs, and
// what the handler returns is dropped.
type runAttempt struct {
	// stop ends the run's context. It may be nil.
	stop func()

	mu    sync.Mutex
	ended error
}

// runAttemptFrom returns the attempt that ctx belongs to. A context made
// outside a pull job gets one of its own.
func runAttemptFrom(ctx context.Context) *runAttempt {
	if attempt, ok := ctx.Value(runAttemptKey{}).(*runAttempt); ok {
		return attempt
	}
	return &runAttempt{}
}

// end ends the attempt with err, unless it has ended already, and returns what
// it ended with.
func (a *runAttempt) end(err error) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.ended != nil {
		return a.ended
	}
	a.ended = err
	warnActivationWrites("%v", err)
	if a.stop != nil {
		a.stop()
	}
	return err
}

// over returns what the attempt ended with, or nil while it goes on.
func (a *runAttempt) over() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ended
}
