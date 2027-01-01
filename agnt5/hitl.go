package agnt5

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/agnt5dev/sdk-go/internal/userresponse"
)

// HITLInputType describes the requested user input shape.
type HITLInputType string

const (
	HITLText        HITLInputType = "text"
	HITLSelect      HITLInputType = "select"
	HITLMultiSelect HITLInputType = "multiselect"
	HITLApproval    HITLInputType = "approval"
)

// HITLOption is one selectable user input option.
type HITLOption struct {
	Label string `json:"label"`
	Value string `json:"value"`
}

// UserInputRequest is emitted when a workflow pauses for user input.
type UserInputRequest struct {
	ID          string         `json:"id"`
	Prompt      string         `json:"prompt"`
	Type        HITLInputType  `json:"type"`
	Options     []HITLOption   `json:"options,omitempty"`
	AllowCustom bool           `json:"allow_custom,omitempty"`
	Skippable   bool           `json:"skippable,omitempty"`
	Metadata    map[string]any `json:"metadata,omitempty"`
}

// WaitingForUserInputError marks an invocation as waiting for user input.
type WaitingForUserInputError struct {
	Request UserInputRequest
	// pause is the metadata of the workflow.paused event, which comes back with
	// the answer.
	pause map[string]string
}

func (e *WaitingForUserInputError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("agnt5: waiting for user input %s", e.Request.ID)
}

// IsWaitingForUserInput reports whether err carries a user-input request.
func IsWaitingForUserInput(err error) bool {
	var target *WaitingForUserInputError
	return errors.As(err, &target)
}

// AskUser returns a replayed response on workflow resume, otherwise emits
// approval.requested and workflow.paused before returning WaitingForUserInputError.
// Inside a durable tool call or a delegated agent, where a run cannot pause, it
// returns a ToolCannotPauseError and asks nothing.
//
// Questions are told apart by their order: in the workflow, and in each step by
// itself. So a run must ask them in the same order each time it is resumed, and
// questions asked at the same time belong in a step each.
//
// When a step with retries is tried again, a question with the same text, type
// and options has the answer it got before. Another one is asked. That is for
// questions the step asks itself, and for those in a step inside it that hasn't
// finished. One that finished keeps its result and asks nothing, also when what
// it asks about has changed. So put what an approval depends on, such as the
// amount, in the inner step's key (StepWithKey). Do the same for a step that asks
// and is called from a goroutine: without a key, it asks again in each try, and
// a resumed run can read the first answer.
//
// Two limits in a step with retries. When a worker is lost right after a try
// failed, before the run paused again, the next question asked in the same place
// can get an answer from before that failure, also if it asks something else. And
// a model called inside the step with the workflow's context, not the one that the
// step's function gets, can still lose a no that a later try got.
func (c *Context) AskUser(request UserInputRequest) (string, error) {
	if c.cannotPause != nil {
		return "", c.cannotPause
	}
	if request.ID == "" {
		request.ID = c.RunID() + ":user-input"
	}
	if request.Type == "" {
		request.Type = HITLText
	}
	asked, err := c.nextQuestion(request)
	if err != nil {
		return "", err
	}
	pauseIndex, answer, answered, err := c.answerTo(asked)
	if err != nil {
		return "", err
	}
	if answered {
		response := ""
		if answer != nil {
			response = *answer
		}
		c.emitHITLResume(pauseIndex, response)
		return response, nil
	}
	// The runtime keeps a run that asked inside a step from workers that would
	// mix up its answers. It can only tell when it knows that the step started,
	// and a step that is saved with one write hasn't said so yet. This comes
	// before the wait below: a step that begins during this call would otherwise
	// still be running when the run pauses, and be cut off.
	for _, activationID := range c.enclosingActivations {
		if err := c.shared.confirmStartOf(c, activationID); err != nil {
			return "", &questionNotAskedError{&unrecordedToolCallError{err}}
		}
	}
	// Pausing releases the run lease and a person may take days to answer, so
	// let other steps finish first: under a released lease they never can. This
	// comes before the metadata below, so the checkpoint holds the steps they
	// completed, and before the question is announced, so nobody answers a pause
	// that hasn't happened.
	if err := c.shared.activity.waitToPause(c, c.enclosingActivations); err != nil {
		return "", err
	}
	stepName := fmt.Sprintf("wait_for_user_%d", pauseIndex)
	stepCorrelationID := newCorrelationID("step")
	stepParentCorrelationID := c.parentCorrelationID()
	workflowCorrelationID := c.componentCorrelationID()
	metadata := c.pauseMetadata(
		request,
		pauseIndex,
		stepName,
		stepCorrelationID,
		stepParentCorrelationID,
	)
	pauseData := map[string]any{
		"question":     request.Prompt,
		"input_type":   request.Type,
		"options":      request.Options,
		"pause_index":  pauseIndex,
		"step_name":    stepName,
		"allow_custom": request.AllowCustom,
		"skippable":    request.Skippable,
	}

	_ = c.Emit(withHITLMetadata(lifecycleEvent(
		"workflow.step.started",
		stepName,
		string(ComponentTypeWorkflow),
		stepCorrelationID,
		stepParentCorrelationID,
		map[string]any{
			"operation": "step",
			"input_data": map[string]any{
				"step_name":    stepName,
				"handler_name": "wait_for_user",
				"input": map[string]any{
					"question":   request.Prompt,
					"input_type": request.Type,
					"options":    request.Options,
				},
			},
		},
	), metadata))
	_ = c.Emit(withHITLMetadata(lifecycleEvent(
		"approval.requested",
		stepName,
		string(ComponentTypeWorkflow),
		stepCorrelationID,
		stepParentCorrelationID,
		map[string]any{
			"question":     request.Prompt,
			"input_type":   request.Type,
			"options":      request.Options,
			"step_key":     stepName,
			"allow_custom": request.AllowCustom,
			"skippable":    request.Skippable,
		},
	), metadata))
	_ = c.Emit(withHITLMetadata(lifecycleEvent(
		"workflow.step.paused",
		stepName,
		string(ComponentTypeWorkflow),
		stepCorrelationID,
		stepParentCorrelationID,
		map[string]any{
			"reason":     "user_input_required",
			"operation":  "step",
			"pause_data": pauseData,
		},
	), metadata))
	workflowPaused := lifecycleEvent(
		"workflow.paused",
		hitlWorkflowName(c),
		string(ComponentTypeWorkflow),
		workflowCorrelationID,
		c.runCorrelationID(),
		map[string]any{
			"reason":     "user_input_required",
			"pause_data": pauseData,
			"metadata":   metadata,
		},
	)
	// Checkpoint metadata is copied verbatim into the next dispatch. Keep
	// event-local cid/pcid/name fields out of that continuation envelope so
	// they cannot overwrite the correlation metadata of post-resume children.
	workflowPaused.Metadata = cloneStringMap(metadata)
	_ = c.Emit(workflowPaused)
	return "", &WaitingForUserInputError{Request: request, pause: metadata}
}

func (c *Context) emitHITLResume(pauseIndex int, response string) {
	metadata := c.invocation.Metadata
	if metadata["pause_reason"] != "user_input_required" {
		return
	}
	if _, ok := metadata["user_response"]; !ok {
		return
	}
	resumedPauseIndex, err := strconv.Atoi(metadata["pause_index"])
	if err != nil || resumedPauseIndex != pauseIndex {
		return
	}
	workflowCorrelationID := strings.TrimSpace(metadata["workflow_correlation_id"])
	if workflowCorrelationID == "" {
		return
	}
	stepName := strings.TrimSpace(metadata["step_name"])
	if stepName == "" {
		stepName = fmt.Sprintf("wait_for_user_%d", pauseIndex)
	}
	stepCorrelationID := strings.TrimSpace(metadata["step_correlation_id"])
	if stepCorrelationID == "" {
		stepCorrelationID = newCorrelationID("step")
	}
	stepParentCorrelationID := strings.TrimSpace(metadata["step_parent_correlation_id"])
	if stepParentCorrelationID == "" {
		stepParentCorrelationID = workflowCorrelationID
	}

	_ = c.Emit(lifecycleEvent(
		"workflow.resumed",
		hitlWorkflowName(c),
		string(ComponentTypeWorkflow),
		workflowCorrelationID,
		c.runCorrelationID(),
		map[string]any{
			"resume_data": map[string]any{
				"response":    response,
				"pause_index": pauseIndex,
			},
		},
	))
	_ = c.Emit(lifecycleEvent(
		"workflow.step.completed",
		stepName,
		string(ComponentTypeWorkflow),
		stepCorrelationID,
		stepParentCorrelationID,
		map[string]any{
			"operation": "step",
			"output_data": map[string]any{
				"step_name":    stepName,
				"handler_name": "wait_for_user",
				"result":       response,
			},
		},
	))
}

func (c *Context) isHITLReplay() bool {
	if c == nil || c.invocation.Metadata["pause_reason"] != "user_input_required" {
		return false
	}
	_, ok := c.invocation.Metadata["user_response"]
	return ok && strings.TrimSpace(c.invocation.Metadata["workflow_correlation_id"]) != ""
}

func hitlWorkflowName(c *Context) string {
	if name := strings.TrimSpace(c.ComponentName()); name != "" {
		return name
	}
	return "workflow"
}

func withHITLMetadata(event Event, metadata map[string]string) Event {
	if event.Metadata == nil {
		event.Metadata = make(map[string]string, len(metadata))
	}
	for key, value := range metadata {
		event.Metadata[key] = value
	}
	return event
}

// RequestApproval asks for a yes/no approval.
//
// Inside a step with retries, an approval counts only for the prompt it was
// given to. If the prompt is another one when the run goes on, the person is
// asked again, so leave out what changes each time, such as the current time.
func (c *Context) RequestApproval(prompt string, metadata map[string]any) (bool, error) {
	response, err := c.AskUser(UserInputRequest{
		Prompt:   prompt,
		Type:     HITLApproval,
		Metadata: cloneAnyMap(metadata),
		Options: []HITLOption{
			{Label: "Approve", Value: "approve"},
			{Label: "Reject", Value: "reject"},
		},
	})
	if err != nil {
		return false, err
	}
	return strings.EqualFold(response, "approve") || strings.EqualFold(response, "approved") || strings.EqualFold(response, "yes"), nil
}

func (c *Context) loadReplayMetadata(metadata map[string]string) {
	if len(metadata) == 0 {
		return
	}
	// The runtime keeps what each pause saved until another of its kind replaces
	// it. So a timer's dispatch still has what the last question saved, beside the
	// sleep's continuation, and an answer's can still have the continuation of an
	// earlier sleep. An answer comes with user_response. The newer of the two
	// loads last.
	//
	// Some runtimes also send the old answer after a timer. So loading must not
	// depend on the order: it takes everything that either has, and the larger
	// count. The newer one has all that the older one had, and counts only grow.
	fromQuestion := func() {
		c.loadStepEvents(metadata["step_events"])
		c.loadCompletedSteps(metadata["completed_steps"])
	}
	fromSleep := func() {
		continuation, _ := decodeDurableContinuation(metadata)
		c.loadStepEvents(string(continuation.StepEvents))
		c.loadCompletedSteps(string(continuation.CompletedSteps))
	}
	if _, answered := metadata["user_response"]; answered {
		fromSleep()
		fromQuestion()
	} else {
		fromQuestion()
		fromSleep()
	}
	if raw, ok := metadata["user_response"]; ok {
		pauseIndex := 0
		if parsed, err := strconv.Atoi(metadata["pause_index"]); err == nil && parsed >= 0 {
			pauseIndex = parsed
		}
		// The pause recorded its question type, and the gateway hands it
		// back with the answer.
		c.shared.userResponses[pauseIndex] = decodeUserResponse(raw, metadata["input_type"])
	}
}

func (c *Context) loadStepEvents(raw string) {
	if strings.TrimSpace(raw) == "" {
		return
	}
	var responses map[string]*string
	if err := json.Unmarshal([]byte(raw), &responses); err == nil {
		for key, value := range responses {
			idx, err := strconv.Atoi(key)
			if err == nil && idx >= 0 {
				c.shared.userResponses[idx] = value
			}
			number, isQuestion := strings.CutPrefix(key, questionKeyPrefix)
			if idx, err := strconv.Atoi(number); isQuestion && err == nil && idx >= 0 && value != nil {
				c.shared.questionIDs[idx] = *value
			}
			number, isAsked := strings.CutPrefix(key, askedKeyPrefix)
			if idx, err := strconv.Atoi(number); isAsked && err == nil && idx >= 0 && value != nil {
				c.shared.questionsAsked[idx] = *value
			}
			number, isUsed := strings.CutPrefix(key, usedKeyPrefix)
			if idx, err := strconv.Atoi(number); isUsed && err == nil && idx >= 0 {
				c.shared.answersUsed[idx] = true
			}
			number, isWithin := strings.CutPrefix(key, withinKeyPrefix)
			if idx, err := strconv.Atoi(number); isWithin && err == nil && idx >= 0 && value != nil {
				c.shared.questionsWithin[idx] = strings.Fields(*value)
			}
			call, isCall := strings.CutPrefix(key, callsKeyPrefix)
			if parent, namespace, ok := strings.Cut(call, " "); isCall && ok && value != nil {
				if count, err := strconv.Atoi(*value); err == nil && count > 0 {
					counter := activationCounter{parentID: parent, namespace: namespace}
					count = max(count, c.shared.callsBefore[counter])
					c.shared.stepCounts[counter], c.shared.callsBefore[counter] = count, count
				}
			}
			if first, isStep := strings.CutPrefix(key, againKeyPrefix); isStep && value != nil {
				if times, err := strconv.Atoi(*value); err == nil && times > 0 {
					c.shared.again[first] = innerAgain{times: max(times, c.shared.again[first].times)}
				}
			}
			if id, isStep := strings.CutPrefix(key, pausedKeyPrefix); isStep && value != nil {
				var paused pausedStep
				if _, err := fmt.Sscanf(*value, "%d:%d", &paused.attempt, &paused.try); err == nil && paused.attempt >= c.shared.paused[id].attempt {
					c.shared.paused[id] = paused
				}
			}
			c.shared.triesCounted = c.shared.triesCounted || key == triesCountedKey
		}
		return
	}
	var events []map[string]any
	if err := json.Unmarshal([]byte(raw), &events); err != nil {
		return
	}
	for _, event := range events {
		stepName, _ := event["step_name"].(string)
		result := event["result"]
		if strings.HasPrefix(stepName, "wait_for_user_") {
			idx, err := strconv.Atoi(strings.TrimPrefix(stepName, "wait_for_user_"))
			if err != nil {
				continue
			}
			text := fmt.Sprint(result)
			c.shared.userResponses[idx] = &text
			continue
		}
		if stepName != "" && result != nil {
			if payload, err := json.Marshal(result); err == nil {
				c.shared.completedSteps[stepName] = payload
			}
		}
	}
}

func (c *Context) loadCompletedSteps(raw string) {
	if strings.TrimSpace(raw) == "" {
		return
	}
	var completed map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &completed); err != nil {
		return
	}
	for key, value := range completed {
		c.shared.completedSteps[key] = append([]byte(nil), value...)
	}
}

func decodeUserResponse(raw, inputType string) *string {
	value, skipped := userresponse.Decode(raw, inputType)
	if skipped {
		return nil
	}
	return &value
}

func (c *Context) pauseMetadata(
	request UserInputRequest,
	pauseIndex int,
	stepName string,
	stepCorrelationID string,
	stepParentCorrelationID string,
) map[string]string {
	metadata := map[string]string{
		"pause_reason":               "user_input_required",
		"pause_index":                strconv.Itoa(pauseIndex),
		"step_name":                  stepName,
		"step_correlation_id":        stepCorrelationID,
		"step_parent_correlation_id": stepParentCorrelationID,
		"workflow_correlation_id":    c.componentCorrelationID(),
		"question":                   request.Prompt,
	}
	if request.Type != "" {
		metadata["input_type"] = string(request.Type)
	}
	if request.AllowCustom {
		metadata["allow_custom"] = "true"
	}
	if request.Skippable {
		metadata["skippable"] = "true"
	}
	if len(request.Options) > 0 {
		if payload, err := json.Marshal(request.Options); err == nil {
			metadata["options"] = string(payload)
		}
	}
	if payload := c.userResponsesJSON(); payload != "" {
		metadata["step_events"] = payload
	}
	if payload := c.completedStepsJSON(); payload != "" {
		metadata["completed_steps"] = payload
	}
	return metadata
}

func (c *Context) userResponsesJSON() string {
	c.shared.hitlMu.Lock()
	defer c.shared.hitlMu.Unlock()
	out := make(map[string]*string, len(c.shared.userResponses)+len(c.shared.questionIDs)+1)
	if c.invocation.noCheckpoints {
		began := durableActivationV1Capability
		out[runBeganKey] = &began
	}
	for idx, response := range c.shared.userResponses {
		out[strconv.Itoa(idx)] = response
	}
	counts := c.shared.triesCounted
	for idx, id := range c.shared.questionIDs {
		out[questionKeyPrefix+strconv.Itoa(idx)] = &id
		// Also when the question was in a step that finishes before one with
		// retries starts.
		counts = counts || strings.Contains(id, ":")
		if asked := c.shared.questionsAsked[idx]; asked != "" {
			out[askedKeyPrefix+strconv.Itoa(idx)] = &asked
		}
		if within := strings.Join(c.shared.questionsWithin[idx], " "); within != "" {
			out[withinKeyPrefix+strconv.Itoa(idx)] = &within
		}
		if c.shared.answersUsed[idx] {
			used := "true"
			out[usedKeyPrefix+strconv.Itoa(idx)] = &used
		}
	}
	c.shared.stepMu.Lock()
	defer c.shared.stepMu.Unlock()
	for _, tries := range c.shared.tries {
		counts = counts || len(tries.calls) > 0
	}
	if counts {
		counted := "true"
		out[triesCountedKey] = &counted
	}
	for first, again := range c.shared.again {
		if again.times > 0 {
			times := intString(again.times)
			out[againKeyPrefix+first] = &times
		}
	}
	for counter, count := range c.shared.callsBefore {
		calls := intString(count)
		out[callsKeyPrefix+counter.parentID+" "+counter.namespace] = &calls
	}
	for id, paused := range c.shared.pausedSteps(c.enclosingActivations) {
		at := fmt.Sprintf("%d:%d", paused.attempt, paused.try)
		out[pausedKeyPrefix+id] = &at
	}
	if len(out) == 0 {
		return ""
	}
	payload, err := json.Marshal(out)
	if err != nil {
		return ""
	}
	return string(payload)
}

func (c *Context) completedStepPayload(stepKey string) ([]byte, bool) {
	c.shared.stepMu.Lock()
	defer c.shared.stepMu.Unlock()
	payload, ok := c.shared.completedSteps[stepKey]
	return append([]byte(nil), payload...), ok
}

// recordCompletedStep caches a step result. runtimeRecorded says the runtime
// holds it as a completed activation: one this worker completed, or one a
// begin replayed. A resumed run gets those back from the runtime.
func (c *Context) recordCompletedStep(stepKey string, payload []byte, runtimeRecorded bool) {
	c.shared.stepMu.Lock()
	defer c.shared.stepMu.Unlock()
	c.shared.completedSteps[stepKey] = append([]byte(nil), payload...)
	if runtimeRecorded {
		c.shared.runtimeRecorded[stepKey] = true
	} else {
		delete(c.shared.runtimeRecorded, stepKey)
	}
}

// completedStepsJSON encodes the step results a pause or sleep continuation
// carries to the resumed run. When this session negotiated
// resume_state_by_reference_v1 it leaves out results the runtime recorded,
// which resume replays through BeginActivation, so the pause doesn't grow
// with earlier work.
func (c *Context) completedStepsJSON() string {
	byReference := c.Metadata(resumeStateByReferenceV1Capability) == "true"
	c.shared.stepMu.Lock()
	defer c.shared.stepMu.Unlock()
	out := make(map[string]json.RawMessage, len(c.shared.completedSteps))
	for key, payload := range c.shared.completedSteps {
		if byReference && c.shared.runtimeRecorded[key] {
			continue
		}
		out[key] = append([]byte(nil), payload...)
	}
	if len(out) == 0 {
		return ""
	}
	payload, err := json.Marshal(out)
	if err != nil {
		return ""
	}
	return string(payload)
}
