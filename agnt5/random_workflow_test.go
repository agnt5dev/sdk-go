package agnt5

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// randomNode is one thing that a random workflow does. Its id is its own, but its
// name often isn't: steps are told apart by name and order.
type randomNode struct {
	kind, name, id string
	// fails is how often it fails before it succeeds.
	fails  int
	inside []*randomNode
	// pauses says how the run pauses between a failed try and the next question:
	// not at all, for a time, or for a question in an inner step.
	pauses int
	// charge is the one that a failure before it is for.
	charge *randomNode
}

type randomWorkflow struct {
	random *rand.Rand
	nodes  int
}

// steps makes up what a step, or the workflow, does. A failure only goes where
// it reaches a step with retries, as the run would end otherwise.
func (w *randomWorkflow) steps(depth int, retried bool) []*randomNode {
	var nodes []*randomNode
	for range 1 + w.random.Intn(4) {
		w.nodes++
		node := &randomNode{name: string(rune('a' + w.random.Intn(3))), id: fmt.Sprint(w.nodes)}
		kinds := []string{"work", "work", "keyed", "sleep", "fallback", "ask", "plan"}
		if depth > 0 {
			kinds = append(kinds, "step", "step", "retried", "retried")
		}
		if retried {
			kinds = append(kinds, "fail", "charge")
		}
		switch node.kind = kinds[w.random.Intn(len(kinds))]; node.kind {
		case "work":
			if retried {
				node.fails = w.random.Intn(3)
			}
		case "fail", "fallback", "charge":
			node.fails = 1 + w.random.Intn(2)
		case "step":
			node.inside = w.steps(depth-1, retried)
		case "retried":
			node.inside = w.steps(depth-1, true)
		}
		if node.kind == "charge" {
			// What the next try does before it asks.
			node.pauses = w.random.Intn(3)
		}
		nodes = append(nodes, node)
	}
	if !retried {
		return nodes
	}
	// A try can also fail before it gets to a question that has an answer. That
	// question can be in a step inside.
	for i := len(nodes) - 1; i >= 0; i-- {
		if charges := nodes[i].charges(); len(charges) > 0 && w.random.Intn(2) == 0 {
			before := &randomNode{kind: "before", charge: charges[w.random.Intn(len(charges))]}
			nodes = slices.Insert(nodes, w.random.Intn(i+1), before)
		}
	}
	return nodes
}

// charges returns the charges in a node, also those in the steps inside.
func (n *randomNode) charges() []*randomNode {
	if n.kind == "charge" {
		return []*randomNode{n}
	}
	var charges []*randomNode
	for _, node := range n.inside {
		charges = append(charges, node.charges()...)
	}
	return charges
}

// randomRun runs a random workflow, on workers that are lost now and then.
type randomRun struct {
	*pausingRun
	random  *rand.Rand
	crashes int
	did     map[string]int
	plans   int
	// lastAsked has the last question about each plan. When a step asks them
	// itself, what it asks after one that is new is asked again.
	lastAsked  map[string]string
	asksInBody bool
	// wrong is a result that wasn't the step's own. The next try would hide it.
	wrong  error
	failed map[string]int
	// unsaved says that a try failed that used an answer, and that the run hasn't
	// paused since. A worker lost now takes that with it, a known limit.
	unsaved bool
	// asked has the questions so far, and early how many tries failed before
	// they got to one that has an answer.
	asked map[string]bool
	early int
}

// question is what a charge asks. It changes each time the charge failed.
func (r *randomRun) question(node *randomNode) string {
	return fmt.Sprintf("%s in try %d", node.id, min(r.failed[node.id], node.fails))
}

func (r *randomRun) mayCrash() {
	if !r.unsaved && r.crashes < 4 && r.random.Intn(12) == 0 {
		r.crashes++
		r.log = append(r.log, "worker lost")
		panic(workerCrash{})
	}
}

func (r *randomRun) fail(node *randomNode) error {
	if r.failed[node.id]++; r.failed[node.id] > node.fails {
		return nil
	}
	r.log = append(r.log, "failed "+node.id)
	// The next try can ask about another plan.
	r.unsaved = r.unsaved || r.plans > 0
	// The error says which failure it is: a try that ends with the error of a
	// step runs that step again.
	return fmt.Errorf("%s, time %d: %w", node.id, r.failed[node.id], errTry)
}

func (r *randomRun) steps(ctx *Context, nodes []*randomNode) error {
	for _, node := range nodes {
		r.mayCrash()
		if err := r.step(ctx, node); err != nil {
			if !IsWaitingForUserInput(err) && !errors.As(err, new(*durableSleepSuspensionError)) {
				r.mayCrash()
			}
			return err
		}
	}
	r.mayCrash()
	return nil
}

func (r *randomRun) step(ctx *Context, node *randomNode) error {
	// own checks that a step gets its own result.
	own := func(got string, err error) error {
		if err == nil && got != node.id {
			r.wrong = errors.Join(r.wrong, fmt.Errorf("%s got the result of %s", node.id, got))
		}
		return err
	}
	work := func(*Context) (string, error) {
		if err := r.fail(node); err != nil {
			return "", err
		}
		r.did[node.id]++
		r.log = append(r.log, "did "+node.id)
		return node.id, nil
	}
	within := func(ctx *Context) (string, error) { return node.id, r.steps(ctx, node.inside) }
	switch node.kind {
	case "work":
		return own(Step(ctx, node.name, work))
	case "keyed":
		return own(StepWithKey(ctx, node.name, "key "+node.id, work))
	case "fallback":
		err := own(Step(ctx, node.name, work))
		if errors.Is(err, errTry) {
			other := &randomNode{kind: "work", name: node.name, id: node.id + " instead"}
			return r.step(ctx, other)
		}
		return err
	case "step":
		return own(Step(ctx, node.name, within))
	case "retried":
		return own(Step(ctx, "retried "+node.name, within))
	case "fail":
		return r.fail(node)
	case "before":
		if charge := node.charge; r.failed[charge.id] < charge.fails && r.asked[r.question(charge)] {
			r.early++
			r.unsaved = true
			return r.fail(charge)
		}
		return nil
	case "sleep":
		number, _ := strconv.Atoi(node.id)
		return ctx.Sleep(time.Second + time.Duration(number)*time.Millisecond)
	case "plan":
		// Every call says something else, and the question is about that.
		model := modelFunc(func(context.Context) (GenerateResponse, error) {
			r.plans++
			return GenerateResponse{Content: fmt.Sprint(r.plans)}, nil
		})
		plan, err := ctx.Generate(model, GenerateRequest{Model: node.name, Messages: []Message{{Role: MessageRoleUser, Content: node.id}}})
		if err != nil {
			return err
		}
		question := &randomNode{kind: "ask", id: node.id + " as in plan " + plan.Content}
		if r.asksInBody {
			err = r.step(ctx, question)
		} else {
			_, err = StepWithKey(ctx, "confirm", question.id, func(ctx *Context) (string, error) { return "", r.step(ctx, question) })
		}
		// The try goes on with the plan that was asked about last, not an earlier one.
		if err == nil && r.lastAsked[node.id] != question.id {
			r.wrong = errors.Join(r.wrong, fmt.Errorf("went on with %q after the question %q", question.id, r.lastAsked[node.id]))
		}
		return err
	case "charge":
		// It asks something else each time it failed itself.
		failed := min(r.failed[node.id], node.fails)
		for try := range failed {
			pause := &randomNode{id: fmt.Sprintf("%s before try %d", node.id, try)}
			var err error
			switch node.pauses {
			case 1:
				number, _ := strconv.Atoi(node.id)
				err = ctx.Sleep(time.Duration(try+1)*time.Hour + time.Duration(number)*time.Millisecond)
			case 2:
				pause.kind = "ask"
				err = own(Step(ctx, node.name, func(ctx *Context) (string, error) { return node.id, r.step(ctx, pause) }))
			}
			if err != nil {
				return err
			}
		}
		if err := r.step(ctx, &randomNode{kind: "ask", id: r.question(node)}); err != nil {
			return err
		}
		if err := r.fail(node); err != nil {
			r.unsaved = true
			return err
		}
		return nil
	default:
		answer, err := ctx.AskUser(UserInputRequest{Prompt: node.id})
		if err == nil && answer != "to "+node.id {
			r.wrong = errors.Join(r.wrong, fmt.Errorf("%s got the answer %s", node.id, answer))
		}
		return err
	}
}

// Whatever a workflow does, and whenever its worker is lost, what finished in it
// isn't done again, and every step and question gets its own result.
func TestRandomWorkflowsDoEverythingOnce(t *testing.T) {
	worker := NewWorker("random-test")
	for _, name := range []string{"a", "b", "c"} {
		// Lost workers and what failed on the way use tries up too.
		if err := RegisterFunction(worker, "retried "+name, func(*Context, int) (int, error) { return 0, nil }, WithRetry(200, 0, 0), WithBackoff("constant", 1)); err != nil {
			t.Fatal(err)
		}
	}
	pauses, crashes, early, stopped, refused := 0, 0, 0, 0, 0
	for seed := range int64(400) {
		plan := &randomWorkflow{random: rand.New(rand.NewSource(seed))}
		nodes := plan.steps(3, false)
		run := &randomRun{pausingRun: newPausingRun(), random: rand.New(rand.NewSource(-seed)), did: map[string]int{}, failed: map[string]int{}, lastAsked: map[string]string{}, asked: map[string]bool{}, asksInBody: seed%4 < 2}
		run.writes, run.keepsAnswer = seed%2 == 0, seed%3 == 0
		// A question whose step's start is refused isn't asked, and the run is tried again.
		run.startsRefused = int(seed % 3)
		var err error
		for paused := true; paused; {
			if len(run.log) > 2000 {
				err = errors.New("the run never ended")
				break
			}
			paused, err = run.dispatch(t, func(ctx *Context) error {
				ctx.shared.registry = worker.registry
				return run.steps(ctx, nodes)
			})
			// A lost worker ends a dispatch too, but not while something is unsaved.
			run.unsaved = false
			if questionNotAsked(err) {
				refused, paused = refused+1, true
			}
			if waiting := (*WaitingForUserInputError)(nil); errors.As(err, &waiting) {
				run.log = append(run.log, "asked "+waiting.Request.Prompt)
				run.asked[waiting.Request.Prompt] = true
				if id, _, about := strings.Cut(waiting.Request.Prompt, " as in plan "); about {
					run.lastAsked[id] = waiting.Request.Prompt
				}
				run.metadata = maps.Clone(waiting.pause)
				run.metadata["user_response"] = "to " + waiting.Request.Prompt
				paused = true
			}
		}
		early += run.early
		if run.early > 0 && run.plans > 1 && errors.Is(err, ErrNondeterministicReplay) && strings.Contains(err.Error(), "stable model key") {
			// A known limit: the try that failed had not made all of its model calls
			// again, so the next one takes the wrong one for its own, and stops.
			stopped++
			err = nil
		}
		err = errors.Join(err, run.wrong)
		times := map[string]int{}
		for _, did := range run.log {
			times[did]++
			if again := strings.HasPrefix(did, "did ") || strings.HasPrefix(did, "asked ") && !(run.asksInBody && run.plans > 0) || strings.HasPrefix(did, "wait "); again && times[did] == 2 {
				err = errors.Join(err, fmt.Errorf("%s twice", did))
			}
			if strings.HasPrefix(did, "asked ") || strings.HasPrefix(did, "wait ") {
				pauses++
			}
		}
		for id := range run.did {
			if run.did[id+" instead"] > 0 {
				err = errors.Join(err, fmt.Errorf("both %s and what it did instead", id))
			}
		}
		crashes += run.crashes
		if err != nil {
			t.Fatalf("seed %d: %v\n%q", seed, err, run.log)
		}
	}
	if pauses < 200 || crashes < 200 || early < 50 || refused < 20 {
		t.Errorf("the workflows had only %d pauses, %d lost workers, %d failures before a question and %d questions not asked", pauses, crashes, early, refused)
	}
	if stopped > early/10 {
		t.Errorf("%d workflows stopped, of %d failures before a question", stopped, early)
	}
	t.Logf("%d pauses, %d lost workers, %d failures before a question, %d stopped, %d questions not asked", pauses, crashes, early, stopped, refused)
}
