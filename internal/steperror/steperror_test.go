package steperror

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"syscall"
	"testing"
	"unicode/utf8"
)

var errBusy = errors.New("busy")

func save(err error) *Failure { return Save(err, Kinds{}) }

// brokenError has no text without a field that is never saved.
type brokenError struct {
	StatusCode int
	parts      []string
}

func (e *brokenError) Error() string { return e.parts[0] }

// hiddenError keeps what it wraps out of its message.
type hiddenError struct{ err error }

func (e hiddenError) Error() string { return "charge failed" }
func (e hiddenError) Unwrap() error { return e.err }

func TestRefusedConnectionStillMatches(t *testing.T) {
	refused := fmt.Errorf("charge: %w", &net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)})
	if !errors.Is(save(refused).Restored(nil), syscall.ECONNREFUSED) {
		t.Fatal("the restored error doesn't match its errno")
	}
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
		if got != tc.want || redactText(got) != tc.want {
			t.Errorf("redacted text = %q, want %q", got, tc.want)
		}
	}
}

type noteError struct{ Note string }

func (e *noteError) Error() string { return "note: " + e.Note }

func TestTextOfASavedFailureHoldsNoSecrets(t *testing.T) {
	const leak = "s3cret-l3ak"
	requested := &url.Error{Op: "Get", URL: "https://x.example/?api_key=" + leak, Err: errBusy}
	noted := &noteError{Note: "Bearer " + leak}
	failure := save(errors.Join(requested, noted, errors.New(strings.Repeat("é", 5000))))
	saved, _ := json.Marshal(failure)
	if sum := digest(requested.Error()); strings.Contains(string(saved), leak) || strings.Contains(string(saved), sum) {
		t.Fatalf("the checkpoint holds a secret or its digest: %s", saved)
	}
	if len(failure.Message) > 4<<10 || !utf8.ValidString(failure.Message) {
		t.Fatalf("the message has %d bytes", len(failure.Message))
	}
	restored := failure.Restored(nil)
	var gotURL *url.Error
	var gotNote *noteError
	if !errors.As(restored, &gotURL) || !errors.As(restored, &gotNote) || !errors.Is(restored, errBusy) {
		t.Fatal("the restored error lost a type or a sentinel")
	}
	if gotURL.URL != "https://x.example/?api_key=REDACTED" || gotNote.Note != "Bearer REDACTED" {
		t.Fatalf("restored %q and %q", gotURL.URL, gotNote.Note)
	}
	if errors.Is(restored, errors.New("Bearer "+leak)) {
		t.Fatal("matched a redacted text")
	}
}

// A check with errors.Is, and a step that fails, never needed the text of every
// error involved, so one that has none must not end the run.
func TestTextThatIsNotUTF8IsCut(t *testing.T) {
	message := Save(errors.New(strings.Repeat("\x80", 4097)), Kinds{}).Message
	if !utf8.ValidString(message) || len(message) > 4<<10 {
		t.Fatalf("the message has %d bytes", len(message))
	}
}

func TestErrorWithoutATextDoesNotPanicWhenSavedOrCompared(t *testing.T) {
	saved := save(hiddenError{&brokenError{StatusCode: 429}}).Restored(nil)
	if errors.Is(saved, &url.Error{}) || errors.Is(saved, &brokenError{}) {
		t.Fatal("an error with no text matches")
	}
	var broken *brokenError
	if !errors.As(saved, &broken) || broken.StatusCode != 429 {
		t.Fatal("the status is lost")
	}
}
