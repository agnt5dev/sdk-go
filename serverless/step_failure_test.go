package serverless

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"
)

var errRetryable = errors.New("try <again> & again")

type apiError struct {
	StatusCode int
	Reason     string `json:"reason"`
}

func (e *apiError) Error() string { return fmt.Sprintf("status %d: %s", e.StatusCode, e.Reason) }

type valueError struct{ Code string }

func (e valueError) Error() string { return "code " + e.Code }

func httpTimeout(t *testing.T) error {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
		}
	}))
	defer server.Close()
	_, err := (&http.Client{Timeout: 5 * time.Millisecond}).Get(server.URL)
	if err == nil {
		t.Fatal("want a timeout")
	}
	return err
}

func missingFile(t *testing.T) error {
	t.Helper()
	_, err := os.Open("/no/such/file")
	return err
}

// A retry loop that goes on only for some errors takes the same way after a
// resume: the saved failure still matches, and the charge doesn't run again.
func TestRetryLoopStillKnowsItsErrorAfterAResume(t *testing.T) {
	is := func(target error) func(error) bool {
		return func(err error) bool { return errors.Is(err, target) }
	}
	for _, tc := range []struct {
		name  string
		err   error
		retry func(error) bool
	}{
		{"a sentinel", errRetryable, is(errRetryable)},
		{"a wrapped sentinel", fmt.Errorf("charge: %w", errRetryable), is(errRetryable)},
		{"a joined sentinel", errors.Join(errors.New("other"), fmt.Errorf("charge: %w", errRetryable)), is(errRetryable)},
		{"a step's own timeout", context.DeadlineExceeded, is(context.DeadlineExceeded)},
		{"a cancelled part of a step", fmt.Errorf("charge: %w", context.Canceled), is(context.Canceled)},
		{"a typed error", fmt.Errorf("charge: %w", &apiError{StatusCode: 429, Reason: "slow & down"}), func(err error) bool {
			var api *apiError
			return errors.As(err, &api) && api.StatusCode == 429 && api.Reason == "slow & down"
		}},
		{"an error that isn't a pointer", valueError{Code: "busy"}, func(err error) bool {
			var value valueError
			return errors.As(err, &value) && value.Code == "busy"
		}},
		{"an HTTP timeout as a deadline", httpTimeout(t), is(context.DeadlineExceeded)},
		{"an HTTP timeout as net.Error", httpTimeout(t), func(err error) bool {
			var netErr net.Error
			return errors.As(err, &netErr) && netErr.Timeout()
		}},
		{"a missing file", missingFile(t), is(fs.ErrNotExist)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempts := 0
			run := newIdentityRun(t, nil, func(_ *identityRun, ctx *Context) (any, error) {
				for {
					charged, err := Step(ctx, "charge", func(context.Context) (string, error) {
						if attempts++; attempts == 1 {
							return "", tc.err
						}
						return "charged", nil
					})
					if err == nil {
						return charged, ctx.Sleep(time.Hour, "wait")
					}
					if !tc.retry(err) {
						return nil, err
					}
				}
			})
			wantEqual(t, "output", run.finish(), any("charged"))
			wantEqual(t, "attempts", attempts, 2)
		})
	}
}

// busyError answers errors.Is itself, which a saved error can't.
type busyError struct{}

func (busyError) Error() string        { return "busy with secret-order" }
func (busyError) Is(target error) bool { return target == errRetryable }

// hiddenError keeps what it wraps out of its message.
type hiddenError struct{ err error }

func (e hiddenError) Error() string { return "charge failed" }
func (e hiddenError) Unwrap() error { return e.err }

type leakyError struct {
	StatusCode    int
	Retryable     bool
	Reason        string
	KeyboardLang  string
	Monkey        string
	APIKey        string
	SigningKey    string
	AccessToken   string
	ClientSECRET  string
	Authorization string
	Tagged        string `json:"api_key"`
	Headers       http.Header
	Tags          []string
	Inner         struct{ Note string }
	Request       *http.Request
	Private       string `json:"-"`
}

func (e *leakyError) Error() string { return fmt.Sprintf("status %d", e.StatusCode) }

// The checkpoint is the customer's run record, so it holds no more of an error
// than a retry loop needs.
func TestSavedFailureHoldsNoCredentials(t *testing.T) {
	const leak = "sk-leaked"
	request, _ := http.NewRequest(http.MethodGet, "https://"+leak+".example", nil)
	request.Header.Set("Authorization", "Bearer "+leak)
	original := &leakyError{
		StatusCode: 429, Retryable: true, KeyboardLang: "en", Monkey: "no", Reason: strings.Repeat("é", 1000),
		APIKey: leak, SigningKey: leak, AccessToken: leak, ClientSECRET: leak, Authorization: leak, Tagged: leak, Private: leak,
		Headers: request.Header, Tags: []string{leak}, Inner: struct{ Note string }{leak}, Request: request,
	}
	attempts := 0
	var restored *leakyError
	run := newIdentityRun(t, nil, func(_ *identityRun, ctx *Context) (any, error) {
		for {
			charged, err := Step(ctx, "charge", func(context.Context) (string, error) {
				if attempts++; attempts == 1 {
					return "", hiddenError{errors.Join(original, errors.New("dial "+leak))}
				}
				return "charged", nil
			})
			if err == nil {
				return charged, ctx.Sleep(time.Hour, "wait")
			}
			if !errors.As(err, &restored) || restored.StatusCode != 429 {
				return nil, err
			}
		}
	})
	run.invoke()
	saved, _ := json.Marshal(run.saved)
	if len(run.saved) == 0 || strings.Contains(string(saved), leak) {
		t.Fatalf("the checkpoint holds a credential: %s", saved)
	}
	run.elapse()
	wantEqual(t, "output", run.finish(), any("charged"))
	want := &leakyError{StatusCode: 429, Retryable: true, KeyboardLang: "en", Monkey: "no", Reason: strings.Repeat("é", 512)}
	wantEqual(t, "restored error", restored, want)
}

// These cases are the same in every AGNT5 SDK.
var redactionCases = []struct{ text, want string }{
	{`Get "https://api.example.com/v1?api_key=s3cret&model=x": EOF`, `Get "https://api.example.com/v1?api_key=REDACTED&model=x": EOF`},
	{`https://x.example/?model=x&Access-Token=a&APIKey=c`, `https://x.example/?model=x&Access-Token=REDACTED&APIKey=REDACTED`},
	{`https://x.example/?api%5Fkey=s3cret`, `https://x.example/?api%5Fkey=REDACTED`},
	{`https://x.example/cb#access_token=s3cret&state=1`, `https://x.example/cb#access_token=REDACTED&state=1`},
	{`https://x.example/?monkey=1&keyboard=en&token=`, `https://x.example/?monkey=1&keyboard=en&token=`},
	{`https://x.example/f?se=1&sig=s3cret&design=x`, `https://x.example/f?se=1&sig=REDACTED&design=x`},
	{`https://x.example/f?X-Amz-Signature=s3cret`, `https://x.example/f?X-Amz-Signature=REDACTED`},
	{`dial host=x;Password=s3cret;db=y`, `dial host=x;Password=REDACTED;db=y`},
	{`postgres://user:p@ss@db.example.com/x failed`, `postgres://REDACTED@db.example.com/x failed`},
	{`https://x.example/@name?x=1`, `https://x.example/@name?x=1`},
	{`401 for Authorization: Bearer abc.def-123`, `401 for Authorization: REDACTED`},
	{`bearer a1 and BASIC dXNlcjpwYXNz rejected`, `bearer REDACTED and BASIC REDACTED rejected`},
	{`https://x.example/?authorization=Bearer s3cret`, `https://x.example/?authorization=REDACTED REDACTED`},
	{`missing bearer token`, `missing bearer token`},
	{"X-Api-Key: s3cret one\nstatus 401", "X-Api-Key: REDACTED\nstatus 401"},
	{`sent Authorization: ApiKey s3cret, got 401`, `sent Authorization: REDACTED`},
	{`request failed: X-Api-Key: s3cret`, `request failed: X-Api-Key: REDACTED`},
	{`https://x.example/?next=https://y.example/?token=s3cret`, `https://x.example/?next=https://y.example/?token=REDACTED`},
	{`proxy-authorization:s3cret`, `proxy-authorization:REDACTED`},
	{`Set-Cookie: sid=s3cret; Path=/`, `Set-Cookie: REDACTED`},
	{`{"x-auth-token": "s3\"cret", "id": 7}`, `{"x-auth-token": "REDACTED", "id": 7}`},
	{`{'Cookie': 'sid=s3cret', 'id': 7}`, `{'Cookie': 'REDACTED', 'id': 7}`},
	{`map[Cookie:[a=s3cret; b=c] Id:[7] X-Api-Key:[s3cret]]`, `map[Cookie:[REDACTED] Id:[7] X-Api-Key:[REDACTED]]`},
	{"\"Set-Cookie\": [\n\"a=s3cret\",\n\"b=c\"\n], 7", `"Set-Cookie": [REDACTED], 7`},
	{`X-Api-Key: "s3cret`, `X-Api-Key: "REDACTED`},
	{`map[Cookie:[] X-Request-Id:[7]]`, `map[Cookie:[] X-Request-Id:[7]]`},
	{`missing cookie: `, `missing cookie: `},
	{`unexpected token: x`, `unexpected token: x`},
	{`invalid api key: check the settings`, `invalid api key: check the settings`},
	{`Basic authentication failed: é`, `Basic authentication failed: é`},
	{``, ``},
}

func TestSecretsInATextAreRedacted(t *testing.T) {
	for _, tc := range redactionCases {
		got := redactText(tc.text)
		wantEqual(t, "redacted text", got, tc.want)
		wantEqual(t, "text redacted twice", redactText(got), tc.want)
	}
}

func TestAFailureWithBrokenTextIsTheStepsFailure(t *testing.T) {
	broken := errors.New(strings.Repeat("\x80", 4097))
	run := newIdentityRun(t, nil, func(_ *identityRun, ctx *Context) (any, error) {
		_, err := Step(ctx, "parse", func(context.Context) (string, error) { return "", broken })
		if err != broken {
			return nil, fmt.Errorf("the step failed with %T", err)
		}
		return "handled", ctx.Sleep(time.Hour, "wait")
	})
	wantEqual(t, "output", run.finish(), any("handled"))
	if message := saveFailure(broken).Message; !utf8.ValidString(message) || len(message) > 4<<10 {
		t.Fatalf("the message has %d bytes", len(message))
	}
}

type noteError struct{ Note string }

func (e *noteError) Error() string { return "note: " + e.Note }

func TestTextOfASavedFailureHoldsNoSecrets(t *testing.T) {
	const leak = "s3cret-l3ak"
	requested := &url.Error{Op: "Get", URL: "https://x.example/?api_key=" + leak, Err: errRetryable}
	noted := &noteError{Note: "Bearer " + leak}
	failure := saveFailure(errors.Join(requested, noted, errors.New(strings.Repeat("é", 5000))))
	saved, _ := json.Marshal(failure)
	if sum := digest(requested.Error()); strings.Contains(string(saved), leak) || strings.Contains(string(saved), sum) {
		t.Fatalf("the checkpoint holds a secret or its digest: %s", saved)
	}
	if len(failure.Message) > 4<<10 || !utf8.ValidString(failure.Message) {
		t.Fatalf("the message has %d bytes", len(failure.Message))
	}
	restored := failure.restored("charge")
	var gotURL *url.Error
	var gotNote *noteError
	if !errors.As(restored, &gotURL) || !errors.As(restored, &gotNote) || !errors.Is(restored, errRetryable) {
		t.Fatal("the restored error lost a type or a sentinel")
	}
	wantEqual(t, "URL", gotURL.URL, "https://x.example/?api_key=REDACTED")
	wantEqual(t, "note", gotNote.Note, "Bearer REDACTED")
	if errors.Is(restored, errors.New("Bearer "+leak)) {
		t.Fatal("matched a redacted text")
	}
}

func TestFailureThatMayNotMatchIsLogged(t *testing.T) {
	refused := fmt.Errorf("charge: %w", &net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)})
	for _, tc := range []struct {
		name string
		err  error
		logs int
	}{
		{"an Is method of its own", fmt.Errorf("charge: %w", busyError{}), 1},
		{"a refused connection", refused, 0},
		{"an HTTP timeout", httpTimeout(t), 0},
		{"a sentinel", errRetryable, 0},
		{"a redacted text", errors.New("refused Bearer s3cret"), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs strings.Builder
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			defer slog.SetDefault(previous)
			attempts := 0
			run := newIdentityRun(t, nil, func(_ *identityRun, ctx *Context) (any, error) {
				for {
					charged, err := Step(ctx, "charge", func(context.Context) (string, error) {
						if attempts++; attempts == 1 {
							return "", tc.err
						}
						return "charged", nil
					})
					if err == nil {
						return charged, ctx.Sleep(time.Hour, "wait")
					}
				}
			})
			wantEqual(t, "output", run.finish(), any("charged"))
			if got := strings.Count(logs.String(), "step=charge"); got != tc.logs {
				t.Fatalf("logged %d warnings, want %d:\n%s", got, tc.logs, logs.String())
			}
			if strings.Contains(logs.String(), "secret-order") {
				t.Fatal("the warning has the error's text")
			}
		})
	}
	if !errors.Is(saveFailure(refused).restored("charge"), syscall.ECONNREFUSED) {
		t.Fatal("the restored error doesn't match its errno")
	}
}

// clientError is shaped like the errors of common API clients: its text comes
// from the request and the response, which aren't saved.
type clientError struct {
	StatusCode int
	Request    *http.Request
	Response   *http.Response
}

func (e *clientError) Error() string {
	return fmt.Sprintf("%s %q: %d", e.Request.Method, e.Request.URL, e.Response.StatusCode)
}

// quietError has the same fields, and doesn't read them.
type quietError struct {
	StatusCode int
	Response   *http.Response
}

func (e *quietError) Error() string { return fmt.Sprintf("status %d", e.StatusCode) }

// brokenError has no text without a field that is never saved.
type brokenError struct {
	StatusCode int
	parts      []string
}

func (e *brokenError) Error() string { return e.parts[0] }

// An error's fields come back only in part, and its Error method may read the
// others. A panic there would come back on every resume.
func TestTextOfARestoredErrorDoesNotPanic(t *testing.T) {
	request, _ := http.NewRequest(http.MethodPost, "https://api.example", nil)
	response := &http.Response{StatusCode: 429}
	for _, tc := range []struct {
		name  string
		err   error
		retry func(error) (matches bool, text string)
		logs  int
	}{
		{"an API client's error", &clientError{StatusCode: 429, Request: request, Response: response}, func(err error) (bool, string) {
			var api *clientError
			return errors.As(err, &api) && api.StatusCode == 429, api.Error()
		}, 0},
		{"a URL error", &url.Error{Op: "Post", URL: "https://api.example", Err: errors.New("reset")}, func(err error) (bool, string) {
			var failed *url.Error
			return errors.As(err, &failed) && failed.Op == "Post", failed.Error()
		}, 0},
		{"a file error", missingFile(t), func(err error) (bool, string) {
			var failed *fs.PathError
			return errors.As(err, &failed) && failed.Op == "open", failed.Error()
		}, 0},
		{"an error whose text doesn't need the empty field", &quietError{StatusCode: 429, Response: response}, func(err error) (bool, string) {
			var api *quietError
			matches := errors.As(err, &api) && api.StatusCode == 429
			return matches && (api.Response == nil || api.Response.StatusCode == 429), api.Error()
		}, 0},
		{"an error whose text can't be made", &brokenError{StatusCode: 429, parts: []string{"busy"}}, func(err error) (bool, string) {
			var api *brokenError
			return errors.As(err, &api) && api.StatusCode == 429, "not read"
		}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs strings.Builder
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			defer slog.SetDefault(previous)
			attempts := 0
			run := newIdentityRun(t, nil, func(_ *identityRun, ctx *Context) (any, error) {
				for {
					charged, err := Step(ctx, "charge", func(context.Context) (string, error) {
						if attempts++; attempts == 1 {
							return "", fmt.Errorf("charge: %w", tc.err)
						}
						return "charged", nil
					})
					if err == nil {
						return charged, ctx.Sleep(time.Hour, "wait")
					}
					matches, text := tc.retry(err)
					if !matches || text == "" {
						return nil, fmt.Errorf("the check no longer matches: %q", text)
					}
				}
			})
			wantEqual(t, "output", run.finish(), any("charged"))
			wantEqual(t, "attempts", attempts, 2)
			if got := strings.Count(logs.String(), "step=charge"); got != tc.logs {
				t.Fatalf("logged %d warnings, want %d:\n%s", got, tc.logs, logs.String())
			}
		})
	}
}

// A check with errors.Is, and a step that fails, never needed the text of every
// error involved, so one that has none must not end the run.
func TestErrorWithoutATextDoesNotPanicWhenSavedOrCompared(t *testing.T) {
	saved := saveFailure(hiddenError{&brokenError{StatusCode: 429}}).restored("charge")
	if errors.Is(saved, &url.Error{}) || errors.Is(saved, &brokenError{}) {
		t.Fatal("an error with no text matches")
	}
	var broken *brokenError
	if !errors.As(saved, &broken) || broken.StatusCode != 429 {
		t.Fatal("the status is lost")
	}
}

// A loop that gives up on one item and goes on: the next item's finished call
// stays its own after a resume, and doesn't run again.
func TestItemAfterAGivenUpOneKeepsItsOwnResult(t *testing.T) {
	run := newIdentityRun(t, nil, func(r *identityRun, ctx *Context) (any, error) {
		var results []string
		for _, item := range []string{"a", "b"} {
			result := item + " given up"
			for range 3 {
				charged, err := Step(ctx, "charge", func(context.Context) (string, error) {
					r.ran = append(r.ran, item)
					if item == "a" {
						return "", &apiError{StatusCode: 429, Reason: "slow down"}
					}
					return "charged " + item, nil
				})
				if err == nil {
					result = charged
					break
				}
				var api *apiError
				if !errors.As(err, &api) || api.StatusCode != 429 {
					return nil, err
				}
			}
			results = append(results, result)
		}
		return results, ctx.Sleep(time.Hour, "wait")
	})
	wantEqual(t, "output", run.finish(), any([]any{"a given up", "charged b"}))
	wantEqual(t, "charges", run.ran, []string{"a", "a", "a", "b"})
}

// A value that JSON can't hold ends the step with an error, as its function
// would. A resumed run gets that error again and doesn't run the step again.
func TestResultThatCannotBeSavedIsAFailure(t *testing.T) {
	attempts := 0
	var failures []string
	run := newIdentityRun(t, nil, func(_ *identityRun, ctx *Context) (any, error) {
		for {
			rate, err := Step(ctx, "rate", func(context.Context) (float64, error) {
				if attempts++; attempts == 1 {
					return math.NaN(), nil
				}
				return 2, nil
			})
			if err == nil {
				return rate, ctx.Sleep(time.Hour, "wait")
			}
			var unsupported *json.UnsupportedValueError
			if !errors.As(err, &unsupported) {
				return nil, err
			}
			failures = append(failures, err.Error())
		}
	})
	wantEqual(t, "output", run.finish(), any(2.0))
	wantEqual(t, "attempts", attempts, 2)
	wantEqual(t, "failures", failures, []string{failures[0], failures[0]})
}
