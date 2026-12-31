package agnt5

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// unavailableAt answers 503 on the numbered requests (from 1) to a path, and
// a completed run on the others. A negative number means every request.
func unavailableAt(t *testing.T, statusCalls, resultCalls []int32, body string) *Client {
	t.Helper()
	var statuses, results atomic.Int32
	busy := func(calls []int32, call int32) bool {
		for _, at := range calls {
			if at < 0 || at == call {
				return true
			}
		}
		return false
	}
	return newHTTPTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls, counter := statusCalls, &statuses
		if strings.HasPrefix(r.URL.Path, "/v1/result/") {
			calls, counter = resultCalls, &results
		}
		if busy(calls, counter.Add(1)) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(body))
			return
		}
		_, _ = w.Write([]byte(`{"run_id":"run-5","status":"completed","output":{"done":true}}`))
	})
}

func TestClientWaitForResultWaitsThrough503(t *testing.T) {
	for _, body := range []string{`{"error":"restarting","error_code":"UNAVAILABLE"}`, `{"message":"restarting"}`, `<html>`, ``} {
		client := unavailableAt(t, []int32{1, 2}, []int32{1}, body)
		result, err := client.WaitForResult(context.Background(), "run-5", 5*time.Second, time.Millisecond)
		if err != nil || !result.IsSuccess() || result.StatusCode != http.StatusOK {
			t.Fatalf("body %q: result=%#v error=%v", body, result, err)
		}
	}
}

func TestClientWaitForResultTimesOutWhen503NeverEnds(t *testing.T) {
	client := unavailableAt(t, []int32{-1}, nil, `{"error":"restarting"}`)
	result, err := client.WaitForResult(context.Background(), "run-5", 30*time.Millisecond, 5*time.Millisecond)
	if err != nil || result.Status != RunStatusTimeout || result.Error == nil || !strings.Contains(result.Error.Message, "last answered 503") {
		t.Fatalf("result=%#v error=%v", result, err)
	}
}

func TestClientWaitForResultReturnsOtherErrorsAtOnce(t *testing.T) {
	var calls atomic.Int32
	client := newHTTPTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	})
	_, err := client.WaitForResult(context.Background(), "run-5", 5*time.Second, time.Millisecond)
	var clientErr *ClientError
	if !errors.As(err, &clientErr) || clientErr.StatusCode != http.StatusUnauthorized || calls.Load() != 1 {
		t.Fatalf("calls=%d error=%v", calls.Load(), err)
	}
}

func TestClientWaitForResultStopsWithItsContextDuring503(t *testing.T) {
	client := unavailableAt(t, []int32{-1}, nil, ``)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := client.WaitForResult(ctx, "run-5", 5*time.Second, 5*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v", err)
	}
}

// A request can outlast the timeout or the context. The next poll is then due
// too, and must not win: each case runs often enough to catch a coin toss.
func TestClientWaitForResultDoesNotTryAgainPastItsEnd(t *testing.T) {
	for range 20 {
		var calls atomic.Int32
		client := newHTTPTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			time.Sleep(15 * time.Millisecond)
			w.WriteHeader(http.StatusServiceUnavailable)
		})
		result, err := client.WaitForResult(context.Background(), "run-5", 5*time.Millisecond, time.Millisecond)
		if err != nil || result.Status != RunStatusTimeout || calls.Load() != 1 {
			t.Fatalf("timeout: calls=%d result=%#v error=%v", calls.Load(), result, err)
		}

		calls.Store(0)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
		_, err = client.WaitForResult(ctx, "run-5", 5*time.Second, time.Millisecond)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) || calls.Load() > 1 {
			t.Fatalf("context: calls=%d error=%v", calls.Load(), err)
		}
	}
}

// A 503 says nothing about the run, whatever its body looks like: a proxy's own
// JSON must not read as the run's output.
func TestClientGetResultIsUnknownOn503(t *testing.T) {
	for _, body := range []string{
		`{}`,
		`{"message":"restarting"}`,
		`{"status":"completed"}`,
		`"restarting"`,
		`<html>`,
		``,
		`{"error":"the server can't be reached right now","error_code":"LEADER_UNAVAILABLE","retry_after_seconds":1}`,
	} {
		client := unavailableAt(t, nil, []int32{1}, body)
		result, err := client.GetResult(context.Background(), "run-5")
		if err != nil {
			t.Errorf("body %q: error=%v", body, err)
			continue
		}
		if result.Status != RunStatusUnknown || result.StatusCode != http.StatusServiceUnavailable || result.IsSuccess() || !result.IsError() || result.Error == nil {
			t.Errorf("body %q: result=%#v", body, result)
		}
	}
}
