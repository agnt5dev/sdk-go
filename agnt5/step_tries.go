package agnt5

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"strings"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"

	"github.com/agnt5dev/sdk-go/internal/goroutine"
)

// A step with retries runs its function again when it fails. Each try counts
// the steps, pauses and questions inside it from the start, as a resumed run
// does. So the first of them is the same one in every try, what finished isn't
// done again, and no question is asked twice.
//
// The failure of a step inside is final in the runtime. The next try runs that
// step again under another key, and the steps inside that one keep the first
// key's activation as their parent, so what they finished is kept too. A failure
// that the function went on from, by finishing another step, stays: otherwise
// the next try could take another way and do the same thing twice.

// againKeyPrefix marks the entries of a pause's step_events that say how often a
// step inside another was run again, by its first activation. Earlier versions
// skip them, as they aren't numbers.
const againKeyPrefix = "a:"

// triesCountedKey is the entry that says that the run paused on a version that
// numbers the steps inside one with retries from the start of each try. Earlier
// ones counted on. It is left out when no step asked and none has retries.
const triesCountedKey = "counts_tries"

// callsKeyPrefix marks the entries that say how many model calls or child agents
// of one name the failed tries of an activation made. Earlier versions skip them.
const callsKeyPrefix = "n:"

// pausedKeyPrefix marks the entries that say at which attempt a pause ended a try
// of a step, and which try that was. Earlier versions skip them.
const pausedKeyPrefix = "p:"

// pausedStep is the latest attempt of a step with retries that a pause ended. The
// next attempt is the same try.
type pausedStep struct{ attempt, try uint32 }

// tryNumber is an attempt of a step without those that only a pause ended. A lost
// worker does use up a try.
func (c *Context) tryNumber(activationID string, attempt uint32) uint32 {
	c.shared.stepMu.Lock()
	defer c.shared.stepMu.Unlock()
	return c.shared.tryNumberLocked(activationID, attempt)
}

func (s *contextShared) tryNumberLocked(activationID string, attempt uint32) uint32 {
	paused, ok := s.paused[activationID]
	if !ok || attempt <= paused.attempt {
		return attempt
	}
	return attempt - paused.attempt - 1 + paused.try
}

// pausedSteps is what a pause inside the enclosing steps saves. stepMu is held.
func (s *contextShared) pausedSteps(enclosing []string) map[string]pausedStep {
	paused := maps.Clone(s.paused)
	for _, id := range enclosing {
		if attempt, retried := s.runningAttempts[id]; retried {
			try := s.tryNumberLocked(id, attempt)
			if !s.startRecorded(id) {
				// The step begins as this attempt again when the run goes on.
				attempt--
			}
			paused[id] = pausedStep{attempt, try}
		}
	}
	return paused
}

// stepBody is one run of a step's function, or of the workflow's.
type stepBody struct {
	// scope names the step in what is counted inside it. Of a step that is run
	// again under another key, it is the first one's.
	scope string
	// within has a hash of the scope of this step and of each one around it.
	within []string
	// attempt is how often the function has run at most. It counts the runs under
	// the step's earlier keys too, and is no lower than for the steps around it.
	attempt uint32
	// retried says that this step or one around it has retries, and again that
	// a try of one of them failed on this worker.
	retried, again bool
	tries          *stepTries
	reached        map[string]int
	// goroutine is the one that the function runs in.
	goroutine string
	inside    []*innerStep
	// questions is how many were asked so far. path is set once this try asked
	// something else than the ones before it.
	questions int
	path      string
	failed    bool
}

// stepTries is what the tries of one step have in common.
type stepTries struct {
	// attempt is the one that the first of them on this worker is.
	attempt uint32
	failed  bool
	calls   map[string][]callNumber
	// mixed has the names that another goroutine called too. Calls can then come
	// in any order, or be missing in a try, and nothing says which is which.
	mixed map[string]bool
}

// callNumber is a call's number in its step, and among all of the run's. The
// second is only there in a run that may hold steps saved by that number.
type callNumber struct{ number, inRun int }

// innerStep is a step inside a try that hasn't finished.
type innerStep struct {
	first, namespace, caller string
	err                      error
	wentOn, uncounted        bool
}

// innerAgain says how often a step was run again, and whether this try is to.
type innerAgain struct {
	times int
	due   bool
}

// inside starts a run of the function of the step or call that scope names.
func (s *contextShared) inside(outer *stepBody, scope string, attempt uint32) *stepBody {
	s.stepMu.Lock()
	defer s.stepMu.Unlock()
	activation := scope
	if first := s.firstTry[scope]; first != "" {
		scope = first
	}
	attempt = max(s.ranLocked(scope, activation, attempt), outer.attempt)
	tries := s.tries[scope]
	if tries == nil {
		tries = &stepTries{attempt: attempt, calls: map[string][]callNumber{}, mixed: map[string]bool{}}
		s.tries[scope] = tries
	}
	return &stepBody{
		scope: scope, within: append(slices.Clip(outer.within), hashText(scope)), attempt: attempt,
		retried: outer.retried, again: outer.again || tries.failed, tries: tries, reached: map[string]int{}, goroutine: goroutine.ID(),
	}
}

// ranLocked notes the attempt that an activation of a step is at. It returns how
// often the step has run under all of its keys.
func (s *contextShared) ranLocked(first, activation string, attempt uint32) uint32 {
	if s.ran[first] == nil {
		s.ran[first] = map[string]uint32{}
	}
	s.ran[first][activation] = max(s.ran[first][activation], attempt)
	var all uint32
	for _, attempts := range s.ran[first] {
		all += attempts
	}
	return all
}

// stepParentID is the activation that steps and pauses begin under here.
func (c *Context) stepParentID() string {
	parent := parentActivationID(c)
	c.shared.stepMu.Lock()
	defer c.shared.stepMu.Unlock()
	if first := c.shared.firstTry[parent]; first != "" {
		return first
	}
	return parent
}

// nextNumber numbers a call. In a later try of a step, the first call of a name
// gets the number that it had in the first try, and so on. A call from another
// goroutine than the function's always gets a new one: with the number of an
// earlier try it could get the result of another branch, and never run.
func (c *Context) nextNumber(namespace string) callNumber {
	parentID, body, shared := c.stepParentID(), c.body, c.shared
	caller := ""
	if body.retried {
		caller = goroutine.ID()
	}
	shared.stepMu.Lock()
	defer shared.stepMu.Unlock()
	newNumber := func() callNumber {
		call := callNumber{number: shared.nextCountLocked(parentID, namespace)}
		if c.invocation.mayHaveCheckpoints {
			call.inRun = shared.numberInRunLocked(namespace)
		}
		return call
	}
	if !body.retried {
		return newNumber()
	}
	calls := body.tries.calls[namespace]
	body.tries.mixed[namespace] = body.tries.mixed[namespace] || caller != body.goroutine
	next, called := body.reached[namespace]
	if caller != body.goroutine || !called && body.tries.mixed[namespace] {
		next = len(calls)
	}
	body.reached[namespace] = next + 1
	if next < len(calls) {
		if parentID != "" {
			shared.callsInside++
		}
		return calls[next]
	}
	call := newNumber()
	body.tries.calls[namespace] = append(calls, call)
	return call
}

// finishedStep notes that a step finished. The function went on to it from the
// steps that failed before.
func (c *Context) finishedStep() {
	if !c.body.retried {
		return
	}
	caller := goroutine.ID()
	c.shared.stepMu.Lock()
	defer c.shared.stepMu.Unlock()
	for _, step := range c.body.inside {
		step.wentOn = step.wentOn || step.err != nil && step.caller == caller
	}
}

// bodyEnded lets the next try run the steps again that made this one fail, and
// marks the answers given in it, also those that this try didn't get to and those
// in the steps inside: the next try can ask something else. It also notes the
// calls made so far that have a new number in each try.
func (c *Context) bodyEnded(err error) {
	var suspension *durableSleepSuspensionError
	if err == nil || errors.As(err, &suspension) || IsWaitingForUserInput(err) {
		return
	}
	shared, step := c.shared, hashText(c.body.scope)
	shared.hitlMu.Lock()
	for number := range shared.userResponses {
		within, known := shared.questionsWithin[number]
		if slices.Contains(within, step) || !known && c.body.retried && shared.questionsAsked[number] != "" {
			shared.answersUsed[number] = true
		}
	}
	shared.hitlMu.Unlock()
	shared.stepMu.Lock()
	defer shared.stepMu.Unlock()
	c.body.tries.failed, c.body.failed = true, true
	parent := parentActivationID(c)
	for counter, count := range shared.stepCounts {
		isCall := strings.HasPrefix(counter.namespace, "model:") || strings.HasPrefix(counter.namespace, "child:")
		if isCall && parent != "" && counter.parentID == parent {
			shared.callsBefore[counter] = count
		}
	}
	for i, step := range c.body.inside {
		// Two steps can fail with the same error. The later one ended this try.
		ended := step.err != nil && errors.Is(err, step.err) && !slices.ContainsFunc(c.body.inside[i+1:], func(later *innerStep) bool {
			return errors.Is(later.err, step.err)
		})
		if step.wentOn && !ended {
			continue
		}
		// The next try gives a mixed name a new number, so the one that failed
		// isn't run again.
		if step.uncounted || c.body.tries.mixed[step.namespace] {
			c.body.tries.mixed[step.namespace] = true
		} else {
			shared.again[step.first] = innerAgain{shared.again[step.first].times + 1, true}
		}
	}
}

// runInnerStep runs a numbered step inside one with retries, under the key of the
// try it is at.
func runInnerStep[T any](ctx *Context, name string, plan activationPlan, run func(*Context, activationPlan) (T, error)) (T, error) {
	shared, parent, key := ctx.shared, ctx.stepParentID(), plan.stableKey
	id := func(key string) string {
		return activationID(ctx.projectID, ctx.RunID(), parent, pb.ActivationKind_ACTIVATION_KIND_STEP, key)
	}
	var zero T
	step := &innerStep{first: id(key), namespace: "step:" + name, caller: goroutine.ID()}
	shared.stepMu.Lock()
	ctx.body.inside = append(ctx.body.inside, step)
	again := shared.again[step.first]
	shared.stepMu.Unlock()
	// The runtime finds a finished step by its key alone, so the key also says
	// which step it is inside.
	keyOf := func(times int) string {
		if times == 0 {
			return key
		}
		outer := sha256.Sum256([]byte(parent))
		return key + "-" + hex.EncodeToString(outer[:6]) + "-again-" + intString(times)
	}
	scope := ctx.withParentCorrelationID(ctx.parentCID)
	scope.triedAgain = true
	for {
		plan.stableKey = keyOf(again.times)
		current := id(plan.stableKey)
		if again.times > 0 {
			shared.stepMu.Lock()
			shared.firstTry[current], shared.again[step.first] = step.first, again
			shared.stepMu.Unlock()
		}
		out, err := run(scope, plan)
		var recorded *ActivationError
		if !errors.As(err, &recorded) || recorded.ActivationID != current || recorded.recorded == notRecorded {
			recorded = nil
		}
		if recorded != nil {
			shared.stepMu.Lock()
			shared.ranLocked(step.first, current, recorded.Attempt)
			shared.stepMu.Unlock()
		}
		if recorded != nil && recorded.recorded == recordedWithTries {
			if again.due {
				// Another worker ran it under this key and was lost.
				again.times++
				continue
			}
			later, findErr := ctx.finishedLater(again.times, keyOf)
			if findErr != nil {
				return zero, findErr
			}
			if later > 0 {
				again.times = later
				continue
			}
			recorded.triesAgain = true
		}
		shared.stepMu.Lock()
		defer shared.stepMu.Unlock()
		if shared.again[step.first].times == again.times {
			shared.again[step.first] = innerAgain{times: again.times}
		}
		if err == nil {
			ctx.body.inside = slices.DeleteFunc(ctx.body.inside, func(other *innerStep) bool { return other == step })
		}
		// Earlier versions ran a failed step again under the next number.
		step.err, step.uncounted = err, recorded != nil && !recorded.triesAgain
		return out, err
	}
}

// finishedLater finds the later try that a failed step finished in, before the
// worker was lost. It returns 0 when there is none.
func (c *Context) finishedLater(times int, keyOf func(int) string) (int, error) {
	if c.checkpointWriter == nil {
		return 0, nil
	}
	for later := times + 1; later < int(c.body.attempt); later++ {
		response, err := findByStepKey(c, keyOf(later))
		if err != nil {
			return 0, err
		}
		if response.GetFound() {
			return later, nil
		}
	}
	return 0, nil
}
