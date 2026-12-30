package agnt5

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
)

// A question is named by the step it is inside and its number there. A resumed
// run replays a finished step without running what is inside it, so a number
// shared with the workflow's own questions would shift them, and one would take
// an answer given to another.
//
// The runtime and the gateway know a question by one number, pause_index, which
// is unique in the run. A pause carries the answers given so far by that number
// in step_events, and beside them which question each number is of:
//
//	{"0": "yes", "q:0": "1f0c…:0", "q:1": "0"}
//
// Versions up to 0.14.1 numbered all of a run's questions together and kept an
// answer by that number alone. A worker can only tell whose such an answer is
// in some runs. It stops the others: an approval given to the wrong question
// can't be taken back.

// questionKeyPrefix marks the entries of step_events that say which question a
// number is of. Earlier versions skip them, as they aren't numbers.
const questionKeyPrefix = "q:"

const unknownQuestionMessage = "this run holds an answer that an earlier version of the SDK saved without saying which " +
	"question it was for, and this worker can't tell. Finish waiting runs on the earlier version before you upgrade, " +
	"or start this run again"

type question struct {
	id string
	// place is the activation the question is inside, or "" outside steps.
	place string
	// runNumber is the number an earlier version gave it, when no step that
	// asked was skipped.
	runNumber int
}

func (c *Context) nextQuestion() question {
	q := question{}
	if execution, inside := c.Activation(); inside {
		q.place = execution.ActivationID
	}
	// A step without an activation is known by its key.
	scope := q.place + c.nowReads.path
	q.id = questionID(scope, c.nextCount(scope, "question"))
	c.shared.hitlMu.Lock()
	defer c.shared.hitlMu.Unlock()
	q.runNumber = c.shared.questionsReached
	c.shared.questionsReached++
	return q
}

func questionID(scope string, number int) string {
	if scope == "" {
		return strconv.Itoa(number)
	}
	step := sha256.Sum256([]byte(scope))
	return hex.EncodeToString(step[:]) + ":" + strconv.Itoa(number)
}

// answerTo returns the number of a question and its answer, if it has one.
func (c *Context) answerTo(q question) (number int, answer *string, answered bool, err error) {
	c.shared.hitlMu.Lock()
	defer c.shared.hitlMu.Unlock()
	number, known := c.numberOf(q)
	if !known {
		if err := c.placeEarlierAnswer(q); err != nil {
			return 0, nil, false, err
		}
		if number, known = c.numberOf(q); !known {
			c.shared.questionIDs[number] = q.id
		}
	}
	answer, answered = c.shared.userResponses[number]
	c.shared.latestAnswerRead = c.shared.latestAnswerRead || c.invocation.Metadata["pause_index"] == strconv.Itoa(number)
	return number, answer, answered, nil
}

// numberOf returns the number q has, or the next free one.
func (c *Context) numberOf(q question) (number int, known bool) {
	next := 0
	for number, id := range c.shared.questionIDs {
		if id == q.id {
			return number, true
		}
		next = max(next, number+1)
	}
	for number := range c.shared.userResponses {
		next = max(next, number+1)
	}
	return next, false
}

// placeEarlierAnswer finds out whether an answer saved by an earlier version is
// for q, and fails when it can't.
func (c *Context) placeEarlierAnswer(q question) error {
	unplaced, last := 0, -1
	for number := range c.shared.userResponses {
		if _, known := c.shared.questionIDs[number]; !known {
			unplaced, last = unplaced+1, max(last, number)
		}
	}
	if unplaced == 0 {
		return nil
	}
	stop := newActivationError(ActivationErrorNondeterministicReplay, unknownQuestionMessage, "", 0, nil)
	if c.invocation.mayHaveCheckpoints || c.Metadata(durableActivationV1Capability) != "true" {
		// Without durable steps, an earlier version paused on a question inside
		// a step with the number and the place of the question before it.
		return stop
	}
	place, known := c.latestAnswerPlace(last)
	if known && unplaced == 1 && last == 0 {
		// The run's only answer, and it was asked before any other question.
		c.shared.questionIDs[0] = questionID(place, 0)
		return nil
	}
	if c.shared.stepMayHaveAsked {
		return stop
	}
	// Every step that asked is run again, so the questions are reached in the
	// order they were in when the earlier version numbered them.
	_, held := c.shared.userResponses[q.runNumber]
	_, placed := c.shared.questionIDs[q.runNumber]
	switch {
	case !held || placed:
		if q.runNumber < last {
			return stop
		}
	case q.runNumber == last && known && place != q.place:
		return stop
	default:
		c.shared.questionIDs[q.runNumber] = q.id
	}
	return nil
}

// latestAnswerPlace is the step in which the question of the latest answer was
// asked, "" outside steps, if that answer is the one with this number. It isn't
// known for a question an agent asked.
func (c *Context) latestAnswerPlace(number int) (place string, known bool) {
	metadata := c.invocation.Metadata
	if _, answered := metadata["user_response"]; !answered || metadata["pause_index"] != strconv.Itoa(number) {
		return "", false
	}
	parent := metadata["step_parent_correlation_id"]
	if strings.HasPrefix(parent, activationIDPrefix) {
		return parent, true
	}
	return "", parent != "" && parent == metadata["workflow_correlation_id"]
}

// hidesLaterAnswer reports whether the result of a finished step inside one with
// retries can hide the latest answer. Earlier versions gave the steps inside a
// new number on each try, so that answer can be for a later try of the finished
// step, however far inside. That needs a step around it that isn't on its first
// attempt, and an earlier answer that may have been given inside a step. The
// finished step's own attempt proves nothing: until a run has a recorded step,
// each is recorded with one write when it ends, and pausing leaves no attempt.
func (c *Context) hidesLaterAnswer() bool {
	c.shared.hitlMu.Lock()
	defer c.shared.hitlMu.Unlock()
	latest, err := strconv.Atoi(c.invocation.Metadata["pause_index"])
	if err != nil || latest == 0 || c.shared.triesCounted || c.shared.latestAnswerRead || c.body.tries.attempt == 1 {
		return false
	}
	if place, known := c.latestAnswerPlace(latest); known && place == "" {
		return false
	}
	for number := range latest {
		if id, placed := c.shared.questionIDs[number]; !placed || strings.Contains(id, ":") {
			return true
		}
	}
	return false
}

// skippedStep notes a step whose body this attempt doesn't run. A question
// inside a step pauses the run, and the step then runs again, so one that
// finished on its first attempt asked nothing. If it asked the latest question,
// its result is what came of the answer.
func (c *Context) skippedStep(activationID string, attempt uint32) {
	c.shared.hitlMu.Lock()
	defer c.shared.hitlMu.Unlock()
	if latest, err := strconv.Atoi(c.invocation.Metadata["pause_index"]); err == nil && activationID != "" {
		place, _ := c.latestAnswerPlace(latest)
		c.shared.latestAnswerRead = c.shared.latestAnswerRead || place == activationID
	}
	c.shared.stepMayHaveAsked = c.shared.stepMayHaveAsked || attempt != 1
}
