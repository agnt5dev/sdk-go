package agnt5

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// nowNamespace names a recorded read in the run, before its position.
	nowNamespace = "now:clock"
	// runTimeMetadata is the run's time when the runtime assigned it.
	runTimeMetadata = "run_time_ns"
	// maxRunTimeDigits is the length of the latest time int64 nanoseconds hold.
	maxRunTimeDigits = 19
)

// Now returns the run's current time, in UTC to the millisecond.
//
// The read is recorded like a step, so a retry or a replay of the run returns
// the same time instead of a new one. Within a run it never returns a time
// earlier than one it returned before. time.Now reads the machine's clock and
// isn't recorded.
//
// Like an unnamed step, a read is known by its position in the run: call Now
// before starting goroutines, not inside them.
//
// In code run without a worker, such as a unit test, it is the machine's time
// and isn't recorded.
//
// The error is what any step returns when it can't be recorded, or the
// context's error when the run is cancelled.
func (c *Context) Now() (time.Time, error) {
	if c == nil {
		return time.Time{}, context.Canceled
	}
	if err := c.Err(); err != nil {
		return time.Time{}, err
	}
	clock := c.shared.clock
	// Text, because nanoseconds don't fit every language's number.
	read := func(context.Context, string) (string, error) {
		return strconv.FormatInt(clock.read(), 10), nil
	}
	key := c.nowReads.nextKey()
	plan, durable, err := activationPlanForStep(c, key, nil)
	if err != nil {
		return time.Time{}, err
	}
	var recorded string
	switch {
	case durable:
		recorded, err = runActivatedStep(c, "now", key, plan, read)
	case c.checkpointWriter != nil || c.shared.registry != nil:
		// A runtime without durable activations remembers steps by key alone,
		// so the key also says which step the read is inside.
		recorded, err = runLegacyStep(c, "now", c.nowReads.path+key, read)
	default:
		return instant(clock.read()), nil
	}
	if err != nil {
		return time.Time{}, err
	}
	ns, err := strconv.ParseInt(recorded, 10, 64)
	if err != nil {
		return time.Time{}, fmt.Errorf("agnt5: decode the recorded time: %w", err)
	}
	clock.observe(ns)
	return instant(ns), nil
}

func instant(ns int64) time.Time { return time.Unix(0, ns).UTC() }

// runClock is one dispatch's clock, shared by every context the dispatch
// makes, because the run's time must not go back between them.
type runClock struct {
	runTimeNS int64
	// hasRunTime is false when the runtime sent no usable time: the machine's
	// clock is read instead.
	hasRunTime bool

	wall func() time.Time
	// sinceArrival is on the steady clock, which a wrong or changed machine
	// clock doesn't move.
	sinceArrival func() time.Duration

	mu     sync.Mutex
	lastNS int64
}

func newRunClock(inv Invocation) *runClock {
	arrivedAt := inv.arrivedAt
	if arrivedAt.IsZero() {
		arrivedAt = time.Now()
	}
	runTimeNS, ok := parseRunTime(inv.Metadata[runTimeMetadata])
	return &runClock{
		runTimeNS:    runTimeNS,
		hasRunTime:   ok,
		wall:         time.Now,
		sinceArrival: func() time.Duration { return time.Since(arrivedAt) },
	}
}

func parseRunTime(value string) (int64, bool) {
	// ParseInt also takes a sign, and any number of leading zeros.
	if len(value) > maxRunTimeDigits || strings.HasPrefix(value, "-") || strings.HasPrefix(value, "+") {
		return 0, false
	}
	ns, err := strconv.ParseInt(value, 10, 64)
	return ns, err == nil
}

// read returns the run's time now, cut to the millisecond as it is recorded,
// so the first read returns exactly what a replay of it does.
func (c *runClock) read() int64 {
	var ns int64
	if c.hasRunTime {
		ns = c.runTimeNS + int64(c.sinceArrival())
	} else {
		ns = c.wall().UnixNano()
	}
	return c.observe(ns - ns%int64(time.Millisecond))
}

// observe takes ns as read, and returns it or the latest read if that is later.
func (c *runClock) observe(ns int64) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastNS = max(c.lastNS, ns)
	return c.lastNS
}

// nowReads counts the reads made directly inside one attempt of a step, or
// outside any step. A retried step then reads its first times again, and a
// replayed one, which skips its body, doesn't shift the reads after it.
type nowReads struct {
	// path is the enclosing steps' keys, on a runtime that remembers steps by
	// key alone. Each has its length before it: a key can hold any text, and
	// no two lists of keys may give the same path.
	path string

	mu   sync.Mutex
	next int
}

func (r *nowReads) nextKey() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := nowNamespace + ":" + intString(r.next)
	r.next++
	return key
}

// withKeyedStep scopes the body of a step remembered by key alone.
func (c *Context) withKeyedStep(stepKey string) *Context {
	child := c.withParentCorrelationID(c.parentCID)
	child.nowReads = &nowReads{path: c.nowReads.path + intString(len(stepKey)) + ":" + stepKey + "/"}
	child.body = c.shared.inside(c.body, child.nowReads.path, 0)
	return child
}
