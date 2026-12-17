package agnt5

import (
	"testing"
	"time"
)

// Every limit holds when there are no events, so a scorer that received none
// passed whatever the agent did.
func TestTraceScorerFailsWithoutEvents(t *testing.T) {
	limits := []TraceAssertion{MaxTokens(1), MaxLMCalls(0), NoErrors(), DurationUnder(time.Millisecond)}
	for name, trace := range map[string][]TraceEvent{"nil": nil, "empty": {}} {
		for _, assertions := range [][]TraceAssertion{limits, nil} {
			got := TraceScorer(trace, assertions)
			if got.Passed || got.Score != 0 || got.Explanation != "No trace provided for glassbox scoring" {
				t.Errorf("%s trace, %d assertions: %+v", name, len(assertions), got)
			}
		}
	}
	if got := TraceScorer([]TraceEvent{{EventType: "run.started"}}, limits[2:3]); !got.Passed {
		t.Errorf("a trace with events and no errors: %+v", got)
	}
}
