package agnt5

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"

	"github.com/agnt5dev/sdk-go/internal/goroutine"
)

// A run can begin on a worker without durable steps and go on with one that has
// them. The first kind saved a step as a checkpoint, which starting an
// activation doesn't look for, so the step would run again.
//
// It also numbered the steps of a name across the whole run, inside other steps
// or not. A finished step isn't run again, so the steps inside it aren't
// counted, and the ones after it get lower numbers than they had. A saved
// result is a step's own only when no such step came between. These tell:
//
//   - A skipped step was saved after everything inside it, so a result saved
//     before that one is of a step inside it.
//   - A step that failed runs again, and what its first try saved came before
//     the failure. Later tries counted on.
//   - Steps that run at the same time were numbered in the order they came.
//
// When a saved result may be the step's own and may be another's, the run
// stops: taking the result could skip the step, and running it could do it
// twice. What was recorded since the upgrade is certain, and comes first.

// The types of the records an earlier version saved a step as.
const (
	checkpointCreated = "checkpoint.created"
	checkpointFailed  = "checkpoint.failed"
)

// runBeganKey is the entry of step_events that says a run began with durable
// steps, so it has no checkpoints to look for. Earlier versions skip it, as it
// isn't a number, and leave it out of the pauses they make.
const runBeganKey = "began"

// beganWithDurableSteps reports whether the run's last pause says so. After a
// crash it says nothing: the worker that crashed can have been an earlier one.
func (inv Invocation) beganWithDurableSteps() bool {
	events := inv.Metadata["step_events"]
	if _, answered := inv.Metadata["user_response"]; !answered {
		// A sleep's timer brings what the sleep kept.
		continuation, _ := decodeDurableContinuation(inv.Metadata)
		events = string(continuation.StepEvents)
	}
	var kept map[string]*string
	if inv.Attempt > 0 || json.Unmarshal([]byte(events), &kept) != nil {
		return false
	}
	began := kept[runBeganKey]
	return began != nil && *began == durableActivationV1Capability
}

// earlierStepsAhead is how many numbers are looked up to find out whether steps
// of a name are saved under a higher one.
const earlierStepsAhead = 32

// earlierSteps is what an attempt knows about a run's checkpoints. stepMu
// guards it.
type earlierSteps struct {
	// The steps this attempt skipped: whether there are any, how far in the
	// journal they reach, and whether that isn't known for one of them.
	skipped        bool
	skippedThrough uint64
	skippedUnknown bool
	// diverged says a step with steps inside it went otherwise than before, so
	// the run may no longer make the calls it made.
	diverged bool
	// elsewhere counts the running steps that another goroutine than the
	// workflow's started.
	elsewhere         int
	hadElsewhere      bool
	workflowGoroutine string
	// highest has the names whose higher numbers were looked up.
	highest map[string]earlierNumbers
}

// earlierStep prepares a step of a run that may have checkpoints. It returns the
// step's saved result, or the context and function to run it with, which it may
// replace by one that returns what is known. finish must be called when the
// step is over.
func earlierStep[T any](ctx *Context, name string, plan activationPlan, fn func(context.Context, string) (T, error)) (scope *Context, body func(context.Context, string) (T, error), finish func(), saved *T, err error) {
	shared := ctx.shared
	leave := shared.enterEarlierStep()
	found, err := findEarlierStep(ctx, name, plan)
	var result T
	if err == nil && found.result != nil {
		if err = json.Unmarshal(found.result, &result); err != nil {
			err = fmt.Errorf("agnt5: decode saved step %q: %w", name, err)
		}
	}
	if err != nil {
		leave()
		return nil, nil, nil, nil, err
	}
	if found.result != nil && found.offset != 0 {
		shared.skippedEarlierStep(found.offset)
		ctx.recordCompletedStep(plan.stableKey, found.result, true)
		leave()
		return nil, nil, nil, &result, nil
	}

	scope = ctx.withParentCorrelationID(ctx.parentCID)
	if found.failedAt != 0 && (scope.earlierFailure == 0 || found.failedAt < scope.earlierFailure) {
		scope.earlierFailure = found.failedAt
	}
	ran := false
	body = func(stepContext context.Context, correlationID string) (T, error) {
		var zero T
		// When this version started the step before, the only result under its
		// key can be that of a step inside it.
		execution, _ := ActivationFromContext(stepContext)
		switch {
		case found.unsure, found.result != nil && execution.Attempt > 1:
			return zero, newActivationError(ActivationErrorNondeterministicReplay, fmt.Sprintf(
				"this run began on an SDK version that numbered steps across the whole run, and it holds a result of a "+
					"step %q that may be of this call or of another one. Start the run again, or finish it on that version. "+
					"StepWithKey names a step without counting", name), "", 0, nil)
		case found.result != nil:
			return result, nil
		case found.failure != nil:
			return zero, found.failure
		}
		ran = true
		before := shared.stepsInside()
		out, err := fn(stepContext, correlationID)
		if failed := err != nil; failed != (found.failedAt != 0) {
			shared.endedOtherwise(failed, shared.stepsInside() > before)
		}
		return out, err
	}
	finish = func() {
		// A failed step's first try saved its steps before the failure, and
		// they are behind the run now too.
		if !ran || found.failedAt != 0 {
			shared.skippedEarlierStep(max(found.offset, found.failedAt))
		}
		leave()
	}
	return scope, body, finish, nil, nil
}

// foundStep is what the run holds for a step.
type foundStep struct {
	// result is the step's saved result. It has no offset when the runtime
	// didn't say what it is of: then a recorded activation comes first.
	result []byte
	offset uint64
	// failedAt is where the step's failure was saved, and failure is the error
	// it had when the workflow went on from there.
	failedAt uint64
	failure  error
	// unsure says a saved result may be this step's and may be another's.
	unsure bool
}

func findEarlierStep(ctx *Context, name string, plan activationPlan) (found foundStep, err error) {
	response, err := findByStepKey(ctx, plan.earlierKey)
	if err != nil {
		return found, err
	}
	record, kind := response.GetRecord(), response.GetRecord().GetEventType()
	// With a key of the caller's, there is nothing to count.
	certain := !plan.numbered || ctx.shared.countsAsBefore("step:"+name, parentActivationID(ctx) != "")
	inOrder := !plan.numbered || ctx.shared.earlierInOrder(record, ctx.earlierFailure)

	switch {
	case response.GetFound() && kind == "":
		// The runtime has only the last result under the key.
		if found.unsure = !certain || !inOrder; !found.unsure {
			found.result = record.GetData()
		}
		return found, nil
	case response.GetFound() && kind == checkpointCreated:
		if found.unsure = !certain || !inOrder; !found.unsure {
			found.result, found.offset = record.GetData(), record.GetOffset()
		}
		return found, nil
	case response.GetFound() && kind == checkpointFailed && certain && inOrder:
		found.failedAt = record.GetOffset()
		higher, err := higherEarlierSteps(ctx, name, plan)
		if higher.finished > plan.earlierNumber {
			// Running it again could succeed, and the workflow would not get
			// to the call that finished.
			found.failure = earlierFailure(record.GetData())
		}
		return found, err
	}
	// The step has no result under this key, or one from since the upgrade.
	// It can have one under a higher key when this one is another step's.
	if kind == checkpointFailed || !certain {
		higher, err := higherEarlierSteps(ctx, name, plan)
		found.unsure = higher.any > plan.earlierNumber
		return found, err
	}
	if plan.numbered && ctx.earlierFailure != 0 {
		// The step around this one failed before it got here, so this try
		// counts further than that one did.
		ctx.shared.endedOtherwise(false, true)
	}
	if plan.earlierKey == plan.stableKey {
		found.offset = record.GetOffset()
	}
	return found, nil
}

// earlierFailure is the error of a step that failed on an earlier version, which
// saved its text only.
func earlierFailure(data []byte) error {
	var saved struct {
		Message string `json:"error_message"`
	}
	if err := json.Unmarshal(data, &saved); err != nil || saved.Message == "" {
		return errors.New("the step failed")
	}
	return errors.New(saved.Message)
}

// earlierNumbers are the highest numbers that an earlier version saved a step of
// one name under, or -1.
type earlierNumbers struct{ finished, any int }

// higherEarlierSteps looks up which steps of this name are saved with a higher
// number. An attempt does it once for a name.
func higherEarlierSteps(ctx *Context, name string, plan activationPlan) (earlierNumbers, error) {
	shared, highest := ctx.shared, earlierNumbers{-1, -1}
	if !plan.numbered {
		return highest, nil
	}
	shared.stepMu.Lock()
	known, looked := shared.earlier.highest[name]
	shared.stepMu.Unlock()
	if looked {
		return known, nil
	}
	for number := plan.earlierNumber + 1; number <= plan.earlierNumber+earlierStepsAhead; number++ {
		response, err := findByStepKey(ctx, "step:"+name+":"+intString(number))
		if err != nil {
			return highest, err
		}
		if !response.GetFound() {
			continue
		}
		switch response.GetRecord().GetEventType() {
		case checkpointCreated, "":
			highest = earlierNumbers{number, number}
		case checkpointFailed:
			highest.any = number
		}
	}
	shared.stepMu.Lock()
	defer shared.stepMu.Unlock()
	if shared.earlier.highest == nil {
		shared.earlier.highest = make(map[string]earlierNumbers)
	}
	shared.earlier.highest[name] = highest
	return highest, nil
}

// findByStepKey reads the result the run holds under a key, whichever step it
// is of.
func findByStepKey(ctx *Context, stepKey string) (*pb.FindByStepKeyResponse, error) {
	request := &pb.FindByStepKeyRequest{ProjectId: ctx.projectID, RunId: ctx.RunID(), StepKey: stepKey}
	for attempt := 0; ; attempt++ {
		response, err := ctx.checkpointWriter.FindByStepKey(ctx, request)
		if err == nil {
			return response, nil
		}
		if isRetryableActivationRPCError(err) && attempt+1 < activationRPCAttempts && waitActivationRPCRetry(ctx, attempt) {
			continue
		}
		return nil, activationRPCError(ctx, "FindByStepKey", err)
	}
}

// enterEarlierStep counts a running step. The function it returns ends that.
func (s *contextShared) enterEarlierStep() (leave func()) {
	if goroutine.ID() == s.earlier.workflowGoroutine {
		return func() {}
	}
	s.stepMu.Lock()
	defer s.stepMu.Unlock()
	s.earlier.elsewhere++
	s.earlier.hadElsewhere = true
	return func() {
		s.stepMu.Lock()
		defer s.stepMu.Unlock()
		s.earlier.elsewhere--
	}
}

// endedOtherwise notes a step that failed before and now gets further, or that
// fails now and didn't.
func (s *contextShared) endedOtherwise(failed, hasInside bool) {
	s.stepMu.Lock()
	defer s.stepMu.Unlock()
	if failed && !s.earlier.hadElsewhere {
		// The run never got past this step, so any result that comes up after
		// it is of a step inside it that this try didn't get to.
		s.earlier.skipped, s.earlier.skippedUnknown = true, true
		return
	}
	s.earlier.diverged = s.earlier.diverged || hasInside
}

// skippedEarlierStep notes a step, or a call that can hold steps, whose body
// this attempt doesn't run. offset is where it was saved, or 0 if that isn't
// known.
func (s *contextShared) skippedEarlierStep(offset uint64) {
	s.stepMu.Lock()
	defer s.stepMu.Unlock()
	s.earlier.skipped = true
	s.earlier.skippedUnknown = s.earlier.skippedUnknown || offset == 0
	s.earlier.skippedThrough = max(s.earlier.skippedThrough, offset)
}

// earlierInOrder reports whether a record was saved after every step skipped so
// far, and by the first try of the steps around it, which failed at failure.
func (s *contextShared) earlierInOrder(record *pb.Record, failure uint64) bool {
	s.stepMu.Lock()
	defer s.stepMu.Unlock()
	known, offset := record.GetEventType() != "", record.GetOffset()
	if failure != 0 && (!known || offset > failure) {
		return false
	}
	return !s.earlier.skipped || (known && !s.earlier.skippedUnknown && offset > s.earlier.skippedThrough)
}

// countsAsBefore reports whether this attempt counts the steps of a name in the
// order the run counted them before, apart from the skipped ones. Only a name
// used inside a step can be out of order.
func (s *contextShared) countsAsBefore(namespace string, nested bool) bool {
	s.stepMu.Lock()
	defer s.stepMu.Unlock()
	if s.earlier.elsewhere == 0 && !s.earlier.diverged {
		return true
	}
	for counter := range s.stepCounts {
		nested = nested || (counter.parentID != "" && counter.namespace == namespace)
	}
	return !nested
}

// numberInRun is the number of the latest step of a name among all of the run's.
// Unnamed pauses counted as steps named "sleep".
func (s *contextShared) numberInRun(namespace string) int {
	s.stepMu.Lock()
	defer s.stepMu.Unlock()
	number := -1
	for counter, count := range s.stepCounts {
		if counter.namespace == namespace || (namespace == rootSleepNamespace && counter.namespace == stepSleepNamespace) {
			number += count
		}
	}
	return number
}

// stepsInside is how many numbered calls were made inside others so far.
func (s *contextShared) stepsInside() int {
	s.stepMu.Lock()
	defer s.stepMu.Unlock()
	inside := 0
	for counter, count := range s.stepCounts {
		if counter.parentID != "" {
			inside += count
		}
	}
	return inside
}
