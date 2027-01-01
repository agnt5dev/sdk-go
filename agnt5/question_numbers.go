package agnt5

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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
// A step with retries can ask something else on a later try, and the answer to
// the try before isn't for it. So for a question in such a step a pause also
// carries a hash of what was asked, as "h:0". When a later try asks something
// else, that question gets a name of its own, which ends in "~" and a hash. In a
// first try, and outside such steps, a question is known by its place alone, as
// its text can hold a time.
//
// The first try on a resumed run can come after one that failed. So a pause also
// marks the answers given in a step before a try of it failed, as "f:0". Those are
// only for a question that asks the same. A try can fail before it gets to a
// question, so a pause also names the steps that each question is inside, as
// "s:0". When a worker is lost after a try failed and before the run pauses, the
// mark is lost too, and nothing tells the two apart. An approval there is
// therefore only ever for what it asked: with another text it is asked again,
// also when all that changed is a time. Other questions keep their answer.
//
// Versions up to 0.14.1 numbered all of a run's questions together and kept an
// answer by that number alone. A worker can only tell whose such an answer is
// in some runs. It stops the others: an approval given to the wrong question
// can't be taken back.

// questionKeyPrefix marks the entries of step_events that say which question a
// number is of. Earlier versions skip them, as they aren't numbers.
const questionKeyPrefix = "q:"

// askedKeyPrefix marks those that say what a question asked. Earlier versions
// skip them too.
const askedKeyPrefix = "h:"

// usedKeyPrefix marks those that say that an answer was given before a try failed.
// Earlier versions skip them too.
const usedKeyPrefix = "f:"

// withinKeyPrefix marks those that name the steps that a question is inside, when
// one of them has retries. Earlier versions skip them too.
const withinKeyPrefix = "s:"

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
	// asked is a hash of what is asked, inside a step with retries.
	asked string
}

func (c *Context) nextQuestion(request UserInputRequest) (question, error) {
	q := question{}
	if execution, inside := c.Activation(); inside {
		q.place = execution.ActivationID
	}
	if c.body.retried {
		return c.nextQuestionOfTry(q, request)
	}
	// A step without an activation is known by its key.
	scope := q.place + c.nowReads.path
	q.id = questionID(scope, c.nextCount(scope, "question"))
	c.shared.hitlMu.Lock()
	defer c.shared.hitlMu.Unlock()
	q.runNumber = c.shared.questionsReached
	c.shared.questionsReached++
	return q, nil
}

// nextQuestionOfTry numbers a question inside a step with retries from the start
// of this try.
func (c *Context) nextQuestionOfTry(q question, request UserInputRequest) (question, error) {
	options, _ := json.Marshal(request.Options)
	q.asked = hashText(string(request.Type) + "\x00" + request.Prompt + "\x00" + string(options))
	c.shared.stepMu.Lock()
	c.shared.callsInside++
	c.shared.stepMu.Unlock()
	c.shared.hitlMu.Lock()
	defer c.shared.hitlMu.Unlock()
	number := c.body.questions
	c.body.questions++
	if c.mayHoldLaterTry() {
		// Earlier versions asked again on each try, under the next number. An
		// answer after this one can be for a second question or a second try.
		here := strings.TrimSuffix(questionID(c.body.scope, 0), "0")
		for later, id := range c.shared.questionIDs {
			_, answered := c.shared.userResponses[later]
			asked, inStep := strings.CutPrefix(id, here)
			if n, err := strconv.Atoi(asked); answered && inStep && err == nil && n > number && c.shared.questionsAsked[later] == "" {
				return q, newActivationError(ActivationErrorNondeterministicReplay, unknownQuestionMessage, "", 0, nil)
			}
		}
	}
	q.id = c.questionHere(questionID(c.body.scope, number), q.asked, request.Type == HITLApproval)
	q.runNumber = c.shared.questionsReached
	if _, known := c.numberOf(q); !known {
		c.shared.questionsReached++
	}
	return q, nil
}

// mayHoldLaterTry reports whether the run may hold an answer to a later try of the
// step c is in, that wasn't reached yet. On its first attempt it had no other.
func (c *Context) mayHoldLaterTry() bool {
	return c.body.retried && c.body.tries.attempt != 1 && !c.shared.latestAnswerRead
}

// questionHere returns the ID of the question asked now, in this place of a step.
// An approval is never given the ID of one that asked something else.
func (c *Context) questionHere(place, asked string, approval bool) string {
	body := c.body
	pathOf := func(asked string) string { return "~" + hashText(body.path+asked) }
	first, known := c.numberOf(question{id: place + body.path})
	if saved := c.shared.questionsAsked[first]; !known || saved == "" || saved == asked {
		return place + body.path
	}
	path := pathOf(asked)
	if _, known := c.numberOf(question{id: place + path}); !known && !body.again && !approval {
		// A resumed run goes on where it paused, at the latest question here.
		latest := body.path
		for number, id := range c.shared.questionIDs {
			if other := pathOf(c.shared.questionsAsked[number]); number > first && id == place+other {
				latest, first = other, number
			}
		}
		if !c.shared.answersUsed[first] {
			path = latest
		}
	}
	body.path = path
	return place + path
}

func hashText(text string) string {
	hash := sha256.Sum256([]byte(text))
	return hex.EncodeToString(hash[:])
}

func questionID(scope string, number int) string {
	if scope == "" {
		return strconv.Itoa(number)
	}
	return hashText(scope) + ":" + strconv.Itoa(number)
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
	if c.shared.questionsAsked[number] == "" {
		c.shared.questionsAsked[number] = q.asked
	}
	if c.body.retried {
		c.shared.questionsWithin[number] = c.body.within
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
	if c.shared.stepMayHaveAsked || c.mayHoldLaterTry() && q.runNumber < last {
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
	if err != nil || latest == 0 || c.shared.triesCounted || !c.mayHoldLaterTry() {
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
