package serverless

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"runtime"
	"strconv"
	"strings"
	"sync"

	"github.com/agnt5dev/sdk-go/internal/steperror"
)

// savedSteps finds and saves the results of a run's steps and pauses. Each call
// is its own step: the first call of a name, the second, and so on.
//
// The versions before knew a step by its name alone, and answered every later
// call from the first result. A run can move between the two, because an
// endpoint's address stays the same when its code changes. So:
//
//   - The first result of a name is saved where the versions before look for
//     it, "step:<name>", and "step@<name>" beside it says which call it is of.
//     They find the finished step and ignore the note.
//   - Later results are saved under "step#<call>:<name>".
//   - A "step:<name>" with no note was saved by a version before. The run may
//     have passed its second call already, on the first one's answer, so that
//     name keeps the old rule until the run ends.
//
// Calls inside a step's function are counted apart from the workflow's own. A
// replay skips the function of a finished step, and the workflow's next call of
// that name would otherwise get the result of the one inside.
type savedSteps struct {
	mu     sync.Mutex
	values map[string]json.RawMessage
	calls  map[stepCall]int
	// old describes what was saved when the invocation began. Results saved
	// since don't change it, so every replay decides the same way.
	old map[string]bool
	// answered are the old names this invocation has answered a call of.
	answered map[string]bool
	// furthest is the last call of each name that finished or saved something
	// inside it, by the label of the name's first call. Going through values for
	// each failure would make a long retry loop slow to replay.
	furthest map[string]int
	// running is the step whose function each goroutine is in.
	running map[string]string
}

type stepCall struct {
	name   string
	number int
	// inside is the step whose function made the call, or empty.
	inside string
}

const (
	stepKeyPrefix     = "step:"
	stepCallPrefix    = "step@"
	laterStepPrefix   = "step#"
	failedStepPrefix  = "fail#"
	oldAnswerNotedKey = "step!"
)

func newSavedSteps(values map[string]json.RawMessage) *savedSteps {
	s := &savedSteps{values: values, calls: map[stepCall]int{}, old: map[string]bool{}, answered: map[string]bool{}, furthest: map[string]int{}, running: map[string]string{}}
	for key, raw := range values {
		if name, ok := strings.CutPrefix(key, stepKeyPrefix); ok && values[stepCallPrefix+name] == nil {
			s.old[name] = true
		}
		if name, ok := strings.CutPrefix(key, stepCallPrefix); ok {
			// Decoded, because the runtime writes the checkpoint again and its
			// JSON can spell the same text with other bytes.
			var position string
			if json.Unmarshal(raw, &position) == nil {
				s.reached(callAt(position, name).label())
			}
		} else if later, ok := strings.CutPrefix(key, laterStepPrefix); ok {
			position, name, _ := strings.Cut(later, ":")
			s.reached(callAt(position, name).label())
		} else if failed, ok := strings.CutPrefix(key, failedStepPrefix); ok {
			position, name, _ := strings.Cut(failed, ":")
			s.reached(callAt(position, name).inside)
		}
	}
	return s
}

// reached notes that the labelled call got further: it finished, or something
// inside it was saved. So did the calls it is inside.
func (s *savedSteps) reached(label string) {
	for label != "" {
		inside, last, nested := cutLast(label, "/")
		if !nested {
			inside, last = "", label
		}
		_, count, _ := strings.Cut(last, "#")
		number, _ := strconv.Atoi(count)
		first := strings.TrimSuffix(label, "#"+count)
		if known, ok := s.furthest[first]; !ok || number > known {
			s.furthest[first] = number
		}
		label = inside
	}
}

func cutLast(text, sep string) (before, after string, found bool) {
	if i := strings.LastIndex(text, sep); i >= 0 {
		return text[:i], text[i+len(sep):], true
	}
	return text, "", false
}

func (s *savedSteps) next(name string) stepCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	call := stepCall{name: name, inside: s.running[goroutineID()]}
	first := call
	call.number = s.calls[first]
	s.calls[first]++
	return call
}

// run runs a step's function, so that the calls it makes are known as inside it.
// A call from a goroutine the function starts isn't: it can't be told from a
// step the workflow runs at the same time.
func (s *savedSteps) run(call stepCall, fn func()) {
	id := goroutineID()
	s.mu.Lock()
	outer, nested := s.running[id]
	s.running[id] = call.label()
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if nested {
			s.running[id] = outer
		} else {
			delete(s.running, id)
		}
	}()
	fn()
}

// goroutineID tells a call made by a step's function from one the workflow makes
// at the same time. Both use the workflow's *Context, because the function gets
// a plain context.Context, so nothing passed to the call says which it is.
func goroutineID() string {
	var buf [64]byte
	// "goroutine 18 [running]: ..."
	fields := bytes.Fields(buf[:runtime.Stack(buf[:], false)])
	if len(fields) < 2 {
		return ""
	}
	return string(fields[1])
}

// escapeName keeps a name from holding the characters that join the parts of a
// key, so two different calls never have the same one.
var escapeName = strings.NewReplacer("%", "%25", "/", "%2F", "#", "%23", ":", "%3A").Replace

// label names the call in the keys of the calls made inside it.
func (c stepCall) label() string {
	label := escapeName(c.name)
	if c.number > 0 {
		label += "#" + strconv.Itoa(c.number)
	}
	if c.inside != "" {
		label = c.inside + "/" + label
	}
	return label
}

// position says which call of its name this is.
func (c stepCall) position() string {
	if c.inside != "" {
		return c.inside + "/" + strconv.Itoa(c.number)
	}
	return strconv.Itoa(c.number)
}

// callAt is the call of the name with this position.
func callAt(position, name string) stepCall {
	inside, last, nested := cutLast(position, "/")
	if !nested {
		inside, last = "", position
	}
	number, _ := strconv.Atoi(last)
	return stepCall{name: name, number: number, inside: inside}
}

// laterKey ends with the name as it is. A position holds no ":", so the first one
// is where the name begins.
func (c stepCall) laterKey(prefix string) string {
	return prefix + c.position() + ":" + c.name
}

// note is what "step@<name>" holds when the result at "step:<name>" is the call's.
func (c stepCall) note() json.RawMessage {
	raw, _ := json.Marshal(c.position())
	return raw
}

// saved returns the call's own result.
func (s *savedSteps) saved(call stepCall) (json.RawMessage, bool) {
	var noted string
	if err := json.Unmarshal(s.values[stepCallPrefix+call.name], &noted); err == nil && noted == call.position() {
		return s.values[stepKeyPrefix+call.name], true
	}
	raw, ok := s.values[call.laterKey(laterStepPrefix)]
	return raw, ok
}

// passed reports whether a call after this one, from the same place, finished or
// saved something inside it. Such a call may have paused in its function, and
// the run then has to go on with it.
func (s *savedSteps) passed(call stepCall) bool {
	first := call
	first.number = 0
	return s.furthest[first.label()] > call.number
}

// result returns what the call returned in an earlier invocation, or the error
// it ended with.
func (s *savedSteps) result(call stepCall) (raw json.RawMessage, found bool, failure error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.old[call.name] {
		if noted := oldAnswerNotedKey + call.name; s.answered[call.name] && s.values[noted] == nil {
			s.values[noted] = json.RawMessage("true")
			slog.Warn("AGNT5 serverless: this run began on an SDK version that treats steps and pauses of one name as one, so a later call got the first one's result; new runs treat each call as its own", "step", call.name)
		}
		s.answered[call.name] = true
		return s.values[stepKeyPrefix+call.name], true, nil
	}
	if raw, ok := s.saved(call); ok {
		return raw, true, nil
	}
	// The workflow went on from this failure to a later call that got further.
	// Trying again could succeed now, and the workflow would then do that
	// later call's work twice, as in a retry loop. A failure with no such call
	// after it is tried again.
	if raw, ok := s.values[call.laterKey(failedStepPrefix)]; ok && s.passed(call) {
		var failure steperror.Failure
		if json.Unmarshal(raw, &failure) == nil && len(failure.Errors) > 0 {
			return nil, false, failure.Restored(func() {
				slog.Warn("AGNT5 serverless: "+steperror.Warning, "step", call.name)
			})
		}
	}
	return nil, false, nil
}

func (s *savedSteps) save(call stepCall, raw json.RawMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reached(call.label())
	delete(s.values, call.laterKey(failedStepPrefix))
	if _, taken := s.values[stepKeyPrefix+call.name]; taken {
		s.values[call.laterKey(laterStepPrefix)] = raw
		return
	}
	s.values[stepKeyPrefix+call.name] = raw
	s.values[stepCallPrefix+call.name] = call.note()
}

// fail saves the error a call ended with. A pause isn't a failure. Neither is an
// error after the invocation itself ended, because the next one tries that call
// again. A step that ran into a timeout of its own did fail.
func (s *savedSteps) fail(ctx *Context, call stepCall, err error) {
	var suspension *Suspension
	if errors.As(err, &suspension) || (ctx.Context != nil && ctx.Err() != nil) {
		return
	}
	raw, marshalErr := json.Marshal(steperror.Save(err, steperror.Kinds{}))
	if marshalErr != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reached(call.inside)
	s.values[call.laterKey(failedStepPrefix)] = raw
}

// timerKey tells two pauses apart. It is the first pause's name, unless the name
// holds a character that keys are joined with.
func (s *savedSteps) timerKey(call stepCall) string {
	if s.old[call.name] {
		return call.name
	}
	return call.label()
}
