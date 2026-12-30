package agnt5

import (
	"context"
	"errors"
	"net/http"
	"testing"
)

// answerWith answers every request with one status and body.
func answerWith(t *testing.T, status int, body string) *Client {
	t.Helper()
	return newHTTPTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	})
}

func readRun(client *Client) map[string]func() (*RunResponse, error) {
	return map[string]func() (*RunResponse, error){
		"Run":       func() (*RunResponse, error) { return client.Run(context.Background(), "greet", nil) },
		"GetResult": func() (*RunResponse, error) { return client.GetResult(context.Background(), "run-5") },
	}
}

// An error answer that isn't about a run, such as a proxy's, must not read as a
// completed run with that answer as its output.
func TestClientErrorAnswerWithoutARunIsAnError(t *testing.T) {
	for _, status := range []int{400, 401, 403, 429, 500, 502, 504} {
		for _, body := range []string{`{}`, `{"message":"try later"}`, `"try later"`, `[]`, `null`, `<html>`, ``} {
			for name, call := range readRun(answerWith(t, status, body)) {
				if name == "Run" && status == http.StatusGatewayTimeout {
					continue // Run answers every 504 with a timeout.
				}
				result, err := call()
				var clientErr *ClientError
				if !errors.As(err, &clientErr) || clientErr.StatusCode != status || clientErr.Body != body || result != nil {
					t.Errorf("%s %d %q: result=%#v error=%v", name, status, body, result, err)
				}
			}
		}
	}
}

func TestClientFailedRunWithAnErrorStatusStaysFailed(t *testing.T) {
	const failed = `{"run_id":"run-5","status":"failed","output":null,"error":"card declined","error_code":"CARD_DECLINED"}`
	for _, status := range []int{400, 422, 500, 502} {
		for name, call := range readRun(answerWith(t, status, failed)) {
			result, err := call()
			if err != nil || result.Status != RunStatusFailed || !result.IsError() || result.RunID != "run-5" || result.Error == nil || result.Error.Code != "CARD_DECLINED" || result.Error.Message != "card declined" {
				t.Errorf("%s %d: result=%#v error=%v", name, status, result, err)
			}
		}
	}
}

// AGNT5's own refusals carry an error and no run. They stay a result, so that
// code reading result.Error keeps working.
func TestClientRefusalWithAnErrorFieldStaysAResult(t *testing.T) {
	for _, status := range []int{400, 401, 403, 429, 500, 502} {
		for name, call := range readRun(answerWith(t, status, `{"error":"refused","error_code":"REFUSED"}`)) {
			result, err := call()
			if err != nil || result.Status != RunStatusUnknown || result.IsSuccess() || result.Error == nil || result.Error.Code != "REFUSED" {
				t.Errorf("%s %d: result=%#v error=%v", name, status, result, err)
			}
		}
	}
}

// A 200 with any JSON is a run's bare output.
func TestClientBareOutputStillReadsAsCompleted(t *testing.T) {
	for name, call := range readRun(answerWith(t, http.StatusOK, `{"message":"hello"}`)) {
		result, err := call()
		if err != nil || !result.IsSuccess() || string(result.Output) != `{"message":"hello"}` {
			t.Errorf("%s: result=%#v error=%v", name, result, err)
		}
	}
}
