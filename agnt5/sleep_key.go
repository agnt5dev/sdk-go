package agnt5

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
)

// An unnamed pause is numbered within the step it is inside, and its key names
// that step. A resumed run replays a finished step without running what is
// inside it, so a number shared with the workflow's own pauses would shift
// them, and one would be taken for a pause that has finished.
//
// Versions up to 0.14.1 numbered them all together, as "sleep:0", "sleep:1",
// and saved a finished one by that key alone. A run that began on one goes on
// here: a key saved without its activation is checked with the runtime, which
// knows each pause by the step it is inside, before a pause takes it.

const (
	sleepKeyPrefix = "sleep:"
	// stepSleepPrefix starts the key of an unnamed pause inside a step. It
	// differs from what WithSleepKey gives, so no key of a caller's is one.
	stepSleepPrefix = "pause:"
	// rootSleepNamespace counts the workflow's own unnamed pauses.
	rootSleepNamespace = "step:sleep"
	// stepSleepNamespace counts the unnamed pauses inside a step.
	stepSleepNamespace = "pause"
	// anotherStepsSleep is the error code of a timer begun only to learn that
	// the saved pause of its key is another step's.
	anotherStepsSleep = "SLEEP_KEY_OF_ANOTHER_STEP"
)

// sleepID is the activation of the pause that key names where c is.
func (c *Context) sleepID(timerKey string) string {
	return activationID(c.projectID, c.RunID(), c.stepParentID(), pb.ActivationKind_ACTIVATION_KIND_TIMER, timerKey)
}

func (c *Context) sleepUnnamed(duration time.Duration) error {
	if _, inside := c.Activation(); inside {
		finished, err := c.finishedOnEarlierVersion(duration)
		if finished || err != nil {
			return err
		}
		timerKey := stepSleepPrefix + c.stepParentID() + ":" + intString(c.nextNumber(stepSleepNamespace).number)
		return c.sleepKeyed(timerKey, duration)
	}
	for {
		// Steps named "sleep" share this count, so runs that have both keep
		// their numbers.
		timerKey := sleepKeyPrefix + intString(c.nextCount("", rootSleepNamespace))
		saved, err := c.savedSleep(timerKey, duration)
		if err != nil {
			return err
		}
		switch saved {
		case sleepFinished:
			return nil
		case sleepOfAnotherStep:
			continue
		}
		begin, request, err := c.beginSleep(timerKey, duration)
		if err != nil {
			return err
		}
		another, err := c.keyOfAnotherStep(timerKey, begin)
		if err != nil {
			c.shared.activity.settledIfAdmitted(begin)
			return err
		}
		if !another {
			return c.waitForSleep(begin, request, duration)
		}
		if err := c.markAnotherSteps(timerKey, begin); err != nil {
			return err
		}
	}
}

type savedSleepState int

const (
	sleepNotSaved savedSleepState = iota
	sleepFinished
	sleepOfAnotherStep
)

// savedSleep reports what this attempt of the run was given about a run-wide
// number: that this pause finished, that the number was another step's, or
// nothing.
func (c *Context) savedSleep(timerKey string, duration time.Duration) (savedSleepState, error) {
	timerID := c.sleepID(timerKey)
	payload, saved := c.completedStepPayload(timerKey)
	if saved {
		var savedID string
		if err := json.Unmarshal(payload, &savedID); err == nil && savedID != "" {
			switch marked := strings.HasPrefix(savedID, anotherStepsSleep); {
			case savedID == timerID:
				return sleepFinished, nil
			case !marked || savedID == anotherStepsMark(timerID):
				return sleepOfAnotherStep, nil
			}
		}
	}
	if fired := c.firedTimer(timerKey); fired == timerID {
		// A fired timer has no result of its own. One under its key is another
		// step's pause, so the numbers moved while the earlier version ran, and
		// this pause may have waited twice under two of them. The next pause
		// could then take the second wait for its own.
		if used, err := c.sleepKeyHasResult(timerKey); err != nil {
			return sleepNotSaved, err
		} else if used {
			return sleepNotSaved, newActivationError(ActivationErrorNondeterministicReplay, fmt.Sprintf(
				"this run began on an SDK version that numbered pauses across the whole run, and %q was the number of two of them. "+
					"Start the run again, or finish it on that version. WithSleepKey names a pause without counting", timerKey), timerID, 0, nil)
		}
		c.recordFinishedSleep(timerKey, timerID, false)
		return sleepFinished, nil
	} else if fired != "" && !saved {
		return sleepNotSaved, unexpectedTimerError(fired)
	}
	if !saved {
		return sleepNotSaved, nil
	}
	return c.finishedSleepOf(timerKey, duration)
}

// finishedSleepOf reports whether the pause that finished under a run-wide
// number, which nothing here says whose it was, is the one c is at. If it is,
// the runtime has it, and a begin can't start it again.
func (c *Context) finishedSleepOf(timerKey string, duration time.Duration) (savedSleepState, error) {
	begin, _, err := c.beginSleep(timerKey, duration)
	if err != nil {
		return sleepNotSaved, err
	}
	switch begin.GetOutcome() {
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_WAIT,
		pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_REPLAY,
		// The pause is there, with another duration or worker version.
		pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_CONFLICT:
		c.recordFinishedSleep(timerKey, begin.GetActivationId(), false)
		return sleepFinished, nil
	case pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE:
		return sleepOfAnotherStep, c.markAnotherSteps(timerKey, begin)
	}
	if markedAnotherSteps(begin) {
		return sleepOfAnotherStep, c.markAnotherSteps(timerKey, begin)
	}
	c.shared.activity.settledIfAdmitted(begin)
	return sleepNotSaved, activationBeginDecisionError(begin, "sleep")
}

// finishedOnEarlierVersion reports whether the pause c is at, inside a step,
// finished under the run-wide number an earlier version gave it.
func (c *Context) finishedOnEarlierVersion(duration time.Duration) (bool, error) {
	for number := c.count("", rootSleepNamespace); ; number++ {
		timerKey := sleepKeyPrefix + intString(number)
		look := c.savedSleep
		if fired := c.firedTimer(timerKey); fired != c.sleepID(timerKey) {
			if _, saved := c.completedStepPayload(timerKey); !saved {
				// A pause that finished in the worker isn't carried to the
				// resumed run. Only the runtime has it.
				if !c.invocation.continued() {
					return false, nil
				}
				if held, err := c.sleepKeyHasResult(timerKey); err != nil || !held {
					return false, err
				}
				look = c.finishedSleepOf
			}
		}
		saved, err := look(timerKey, duration)
		if err != nil {
			return false, err
		}
		if saved == sleepFinished {
			// The workflow's next pause was numbered after this one.
			c.countFrom("", rootSleepNamespace, number+1)
			return true, nil
		}
	}
}

// keyOfAnotherStep reports whether the workflow's pause, which the runtime
// answered with begin, has a number that a pause inside a step used on an
// earlier version. That is so when the runtime never had the workflow's pause
// of that number, and still holds a finished one.
func (c *Context) keyOfAnotherStep(timerKey string, begin *pb.BeginActivationResponse) (bool, error) {
	if markedAnotherSteps(begin) {
		return true, nil
	}
	first := begin.GetOutcome() == pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE && begin.GetAttempt() == 1
	if !first || !c.invocation.continued() {
		return false, nil
	}
	return c.sleepKeyHasResult(timerKey)
}

// sleepKeyHasResult reports whether a pause of this key, inside whichever step,
// finished without suspending the run.
func (c *Context) sleepKeyHasResult(timerKey string) (bool, error) {
	if c.checkpointWriter == nil {
		return false, nil
	}
	response, err := findByStepKey(c, timerKey)
	return response.GetFound(), err
}

// anotherStepsMark is what is saved under a number that isn't the pause
// timerID's. It names that pause, as the number is still its owner's.
func anotherStepsMark(timerID string) string {
	return anotherStepsSleep + ":" + timerID
}

func markedAnotherSteps(begin *pb.BeginActivationResponse) bool {
	return begin.GetOutcome() == pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_UNKNOWN_OUTCOME &&
		begin.GetUnknownOutcome().GetErrorCode() == anotherStepsSleep
}

// markAnotherSteps notes that a key is another step's, here and in the
// runtime: a worker that dies before the next pause must read it the same way.
func (c *Context) markAnotherSteps(timerKey string, begin *pb.BeginActivationResponse) error {
	if begin.GetOutcome() == pb.BeginActivationOutcome_BEGIN_ACTIVATION_OUTCOME_EXECUTE {
		failed, err := c.activationWriter.FailActivation(c, &pb.FailActivationRequest{
			ProjectId:                c.projectID,
			RunId:                    c.RunID(),
			ActivationId:             begin.GetActivationId(),
			Attempt:                  begin.GetAttempt(),
			FenceToken:               cloneBytes(begin.GetFenceToken()),
			ErrorCode:                anotherStepsSleep,
			ErrorData:                inlineActivationPayload([]byte(`{"message":"an earlier SDK version gave this number to a pause inside a step"}`)),
			ExternalOutcomeCertainty: pb.ActivationExternalOutcomeCertainty_ACTIVATION_EXTERNAL_OUTCOME_CERTAINTY_NO_EFFECT,
		})
		if err != nil {
			return err
		}
		if !failed.GetAccepted() {
			return newActivationError(ActivationErrorUnknownOutcome, "runtime did not accept the end of an unused timer", begin.GetActivationId(), begin.GetAttempt(), nil)
		}
	}
	c.recordCompletedStep(timerKey, []byte(strconv.Quote(anotherStepsMark(begin.GetActivationId()))), false)
	return nil
}
