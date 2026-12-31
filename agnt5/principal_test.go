package agnt5

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

const (
	principalTestSecret = "MARKERtoken"
	principalTestURL    = "https://connect.example.com/connect/" + principalTestSecret
	principalTestLink   = `{"url":"` + principalTestURL + `","expires_at":"2026-12-23T18:15:00Z"}`
	principalTestGitHub = `{"connected_account_id":"3f0c0f0e","provider":"github","state":"active","scopes":["read:user","repo"],"provider_account_id":"octocat","connected_at":"2026-12-23T18:00:00Z"}`
	// What the API answers for an account connected with a pasted key.
	principalTestResend = `{"connected_account_id":"77aa","provider":"resend","state":"active","scopes":[],"provider_account_id":null,"connected_at":"2026-12-23T18:00:00.123456789Z"}`
)

type sentRequest struct {
	method, path, body string
	header             http.Header
}

// principalGateway is a local HTTP server that gives one answer and keeps what
// it was sent.
type principalGateway struct {
	*Client
	status int
	body   string
	sent   []sentRequest
}

func newPrincipalGateway(t *testing.T, status int, body string) *principalGateway {
	t.Helper()
	gateway := &principalGateway{status: status, body: body}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		gateway.sent = append(gateway.sent, sentRequest{r.Method, r.RequestURI, string(body), r.Header})
		w.WriteHeader(gateway.status)
		_, _ = io.WriteString(w, gateway.body)
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL, WithAPIKey("agnt5_sk_test"))
	if err != nil {
		t.Fatal(err)
	}
	gateway.Client = client
	return gateway
}

// principalCalls are the calls on a principal, returning only their error.
var principalCalls = map[string]func(context.Context, *PrincipalProxy) error{
	"ConnectLink": func(ctx context.Context, p *PrincipalProxy) error {
		_, err := p.ConnectLink(ctx, "github")
		return err
	},
	"Accounts.List": func(ctx context.Context, p *PrincipalProxy) error {
		_, err := p.Accounts().List(ctx)
		return err
	},
	"Accounts.Revoke": func(ctx context.Context, p *PrincipalProxy) error {
		return p.Accounts().Revoke(ctx, "account-1")
	},
}

func TestConnectLinkReturnsTheURLAndItsExpiry(t *testing.T) {
	gateway := newPrincipalGateway(t, http.StatusCreated, principalTestLink)
	link, err := gateway.Principal("u_sam").ConnectLink(context.Background(), "github", WithConnectLinkReturnTo("https://app.example.com/settings"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if link.URL != principalTestURL || !link.ExpiresAt.Equal(time.Date(2026, 12, 23, 18, 15, 0, 0, time.UTC)) {
		t.Errorf("URL %q, ExpiresAt %v", link.URL, link.ExpiresAt)
	}
	sent := gateway.sent[0]
	if sent.method != http.MethodPost || sent.path != "/v1/principals/u_sam/connect-links" || sent.header.Get("X-API-KEY") != "agnt5_sk_test" {
		t.Errorf("sent %+v", sent)
	}
	if sent.body != `{"provider":"github","return_to":"https://app.example.com/settings"}` {
		t.Errorf("body %s", sent.body)
	}
}

func TestConnectLinkSendsReturnToOnlyWhenGiven(t *testing.T) {
	gateway := newPrincipalGateway(t, http.StatusCreated, principalTestLink)
	sam := gateway.Principal("u_sam")
	// An empty address is the caller's mistake, which the API refuses.
	for want, opts := range map[string][]ConnectLinkOption{
		`{"provider":"github"}`:                nil,
		`{"provider":"github","return_to":""}`: {WithConnectLinkReturnTo("")},
	} {
		if _, err := sam.ConnectLink(context.Background(), "github", opts...); err != nil {
			t.Fatal(err)
		}
		if got := gateway.sent[len(gateway.sent)-1].body; got != want {
			t.Errorf("body %s, want %s", got, want)
		}
	}
}

func TestAccountsListReturnsThePrincipalsAccounts(t *testing.T) {
	gateway := newPrincipalGateway(t, http.StatusOK, `{"accounts":[`+principalTestGitHub+`,`+principalTestResend+`]}`)
	accounts, err := gateway.Principal("u_sam").Accounts().List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := []ConnectedAccountInfo{
		{ConnectedAccountID: "3f0c0f0e", Provider: "github", State: ConnectedAccountStateActive, Scopes: []string{"read:user", "repo"},
			ProviderAccountID: "octocat", ConnectedAt: time.Date(2026, 12, 23, 18, 0, 0, 0, time.UTC)},
		{ConnectedAccountID: "77aa", Provider: "resend", State: ConnectedAccountStateActive, Scopes: []string{},
			ConnectedAt: time.Date(2026, 12, 23, 18, 0, 0, 123456789, time.UTC)},
	}
	if !reflect.DeepEqual(accounts, want) {
		t.Errorf("got %+v, want %+v", accounts, want)
	}
	sent := gateway.sent[0]
	if sent.method != http.MethodGet || sent.path != "/v1/principals/u_sam/accounts" || sent.header.Get("X-API-KEY") != "agnt5_sk_test" || sent.body != "" {
		t.Errorf("sent %+v", sent)
	}
}

func TestAccountsListSaysWhyAnAccountCantBeUsed(t *testing.T) {
	with := func(fields string) string { return strings.TrimSuffix(principalTestGitHub, "}") + fields + "}" }
	gateway := newPrincipalGateway(t, http.StatusOK, `{"accounts":[`+
		with(`,"reason":"permission_missing","reason_since":"2026-12-24T09:30:00Z","missing_scopes":["gist"]`)+`,`+
		with(`,"reason":null,"reason_since":null,"missing_scopes":[]`)+`]}`)
	accounts, err := gateway.Principal("u_sam").Accounts().List(context.Background())
	if err != nil || len(accounts) != 2 {
		t.Fatalf("got %v, %v", accounts, err)
	}
	if got := accounts[0]; got.State != ConnectedAccountStateActive || got.Reason != ReasonPermissionMissing ||
		!got.ReasonSince.Equal(time.Date(2026, 12, 24, 9, 30, 0, 0, time.UTC)) || !reflect.DeepEqual(got.MissingScopes, []string{"gist"}) {
		t.Errorf("got %+v", got)
	}
	if got := accounts[1]; got.Reason != "" || !got.ReasonSince.IsZero() || len(got.MissingScopes) != 0 {
		t.Errorf("got %+v, want no reason", got)
	}
}

func TestAccountsListOfNoneAndOfWhatANewerRuntimeAdds(t *testing.T) {
	gateway := newPrincipalGateway(t, http.StatusOK, `{"accounts":[]}`)
	if accounts, err := gateway.Principal("u_sam").Accounts().List(context.Background()); err != nil || len(accounts) != 0 {
		t.Errorf("got %v, %v", accounts, err)
	}
	gateway.body = `{"accounts":[` + strings.Replace(principalTestGitHub, `"active"`, `"sleeping","new":1`, 1) + `],"next":"x"}`
	accounts, err := gateway.Principal("u_sam").Accounts().List(context.Background())
	if err != nil || len(accounts) != 1 || accounts[0].State != "sleeping" {
		t.Errorf("got %v, %v", accounts, err)
	}
}

func TestRevokeEndsOneAccount(t *testing.T) {
	gateway := newPrincipalGateway(t, http.StatusOK, `{"connected_account_id":"a/b","state":"revoked","key_still_valid":true}`)
	accounts := gateway.Principal("u_sam").Accounts()
	if err := accounts.Revoke(context.Background(), " a/b "); err != nil {
		t.Fatal(err)
	}
	if sent := gateway.sent[0]; sent.method != http.MethodDelete || sent.path != "/v1/principals/u_sam/accounts/a%2Fb" || sent.body != "" || sent.header.Get("X-API-KEY") != "agnt5_sk_test" {
		t.Errorf("sent %+v", sent)
	}

	gateway.status, gateway.body = http.StatusNotFound, `{"error":"No such account.","error_code":"CONNECTED_ACCOUNT_NOT_FOUND"}`
	for id, sent := range map[string]int{"someone-elses": 2, " ": 2} {
		err := accounts.Revoke(context.Background(), id)
		var refused *CredentialBrokerError
		if !errors.Is(err, ErrConnectedAccountNotFound) || errors.Is(err, ErrConnectLink) || !errors.As(err, &refused) ||
			refused.Code != "connected_account_not_found" || refused.Retryable || refused.ConnectedAccountID != strings.TrimSpace(id) {
			t.Errorf("%q: %+v", id, err)
		}
		if len(gateway.sent) > sent {
			t.Errorf("%q: %d requests", id, len(gateway.sent))
		}
	}
}

func TestPrincipalsUserIDIsOneEncodedPathSegment(t *testing.T) {
	for userID, segment := range map[string]string{
		"u/sam":       "u%2Fsam",
		"../../runs":  "..%2F..%2Fruns",
		".":           "%2E",
		"..":          "%2E%2E",
		"sam smith":   "sam%20smith",
		"sam?x=1#y":   "sam%3Fx=1%23y",
		"50%2F":       "50%252F",
		"zoë":         "zo%C3%AB",
		"  u_sam\n":   "u_sam",
		"//evil.test": "%2F%2Fevil.test",
	} {
		gateway := newPrincipalGateway(t, http.StatusOK, `{"accounts":[],"state":"revoked",`+principalTestLink[1:])
		for name, call := range principalCalls {
			if err := call(context.Background(), gateway.Principal(userID)); err != nil {
				t.Fatalf("%s for %q: %v", name, userID, err)
			}
			want := "/v1/principals/" + segment + map[string]string{"ConnectLink": "/connect-links", "Accounts.List": "/accounts", "Accounts.Revoke": "/accounts/account-1"}[name]
			if got := gateway.sent[len(gateway.sent)-1].path; got != want {
				t.Errorf("%s for %q went to %s, want %s", name, userID, got, want)
			}
		}
	}
}

func TestPrincipalWithoutAUserIDSendsNothing(t *testing.T) {
	gateway := newPrincipalGateway(t, http.StatusOK, `{}`)
	for name, call := range principalCalls {
		for _, empty := range []string{"", " \t\n"} {
			if err := call(context.Background(), gateway.Principal(empty)); !errors.Is(err, ErrUserIDRequired) {
				t.Errorf("%s for %q: %v", name, empty, err)
			}
		}
	}
	if len(gateway.sent) != 0 {
		t.Errorf("sent %v", gateway.sent)
	}
}

func TestARefusedLinkMatchesErrConnectLink(t *testing.T) {
	for _, reason := range []ConnectLinkProblem{ConnectLinkProviderNotSupported, ConnectLinkNoOAuthApp, ConnectLinkReturnToNotAllowed, "a_newer_reason"} {
		gateway := newPrincipalGateway(t, http.StatusBadRequest,
			`{"error":"This environment has no OAuth app for github.","error_code":"CONNECT_LINK_REFUSED","reason":"`+string(reason)+`","provider":"github"}`)
		_, err := gateway.Principal("u_sam").ConnectLink(context.Background(), "github")
		if !errors.Is(err, ErrConnectLink) {
			t.Fatalf("%s: %v doesn't match ErrConnectLink", reason, err)
		}
		var refused *CredentialBrokerError
		if !errors.As(err, &refused) || refused.ConnectLink != reason || refused.Provider != "github" || refused.Code != "CONNECT_LINK_REFUSED" || refused.Retryable {
			t.Errorf("%s: %+v", reason, refused)
		}
		if !strings.HasPrefix(err.Error(), "agnt5: ") || !strings.Contains(err.Error(), "no OAuth app for github") {
			t.Errorf("message %q", err)
		}
	}
}

func TestPrincipalRefusalsKeepTheAPIsCode(t *testing.T) {
	for _, refusal := range []struct {
		status    int
		body      string
		code      string
		retryable bool
	}{
		{403, `{"error":"insufficient scope: this operation requires the ` + "`accounts`" + ` scope","error_code":"INSUFFICIENT_SCOPES","required_scope":"accounts"}`, "scope_required", false},
		{400, `{"error":"bad","error_code":"INVALID_PRINCIPAL"}`, "INVALID_PRINCIPAL", false},
		{401, `{"error":"bad","error_code":"INVALID_API_KEY"}`, "INVALID_API_KEY", false},
		{403, `{"error":"bad","error_code":"KEY_NOT_FOR_ENVIRONMENT"}`, "KEY_NOT_FOR_ENVIRONMENT", false},
		{404, `{"error":"off","error_code":"CONNECTED_ACCOUNTS_NOT_ENABLED"}`, "CONNECTED_ACCOUNTS_NOT_ENABLED", false},
		{503, `{"error":"try again","error_code":"CONNECT_LINKS_UNAVAILABLE"}`, "CONNECT_LINKS_UNAVAILABLE", true},
		{429, `{"error":"slow down"}`, "http_429", true},
		// A gateway older than these routes has no such path.
		{404, ``, "CONNECTED_ACCOUNTS_NOT_ENABLED", false},
		{401, `{"error":"authentication required"}`, "http_401", false},
		{502, `<html>bad gateway</html>`, "http_502", true},
		{400, `[1]`, "http_400", false},
		{400, `{"error":{"message":"nested"},"error_code":"NEWER"}`, "NEWER", false},
	} {
		gateway := newPrincipalGateway(t, refusal.status, refusal.body)
		for name, call := range principalCalls {
			gateway.sent = nil
			err := call(context.Background(), gateway.Principal("u_sam"))
			var refused *CredentialBrokerError
			if !errors.As(err, &refused) || refused.Code != refusal.code || refused.Retryable != refusal.retryable || errors.Is(err, ErrConnectLink) {
				t.Errorf("%s, %d %s: %+v", name, refusal.status, refusal.body, refused)
				continue
			}
			var answer *ClientError
			if !errors.As(err, &answer) || answer.StatusCode != refusal.status {
				t.Errorf("%s, %d: the cause is %v", name, refusal.status, refused.Cause)
			}
			if !strings.HasPrefix(err.Error(), "agnt5: ") || (refusal.code == "scope_required" && !strings.Contains(err.Error(), "`accounts` scope")) {
				t.Errorf("message %q", err)
			}
			// Asking again is the caller's choice.
			if len(gateway.sent) != 1 {
				t.Errorf("%s, %d: %d requests", name, refusal.status, len(gateway.sent))
			}
		}
	}
}

func TestAConnectLinksURLIsNotPrinted(t *testing.T) {
	link := ConnectLink{URL: principalTestURL, ExpiresAt: time.Date(2026, 12, 23, 18, 15, 0, 0, time.UTC)}
	var logged bytes.Buffer
	for _, logger := range []*slog.Logger{slog.New(slog.NewTextHandler(&logged, nil)), slog.New(slog.NewJSONHandler(&logged, nil))} {
		logger.Info("made", "link", link, "pointer", &link)
	}
	shown := []string{logged.String(), link.String(), link.GoString()}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x"} {
		shown = append(shown, fmt.Sprintf(verb, link), fmt.Sprintf(verb, &link), fmt.Sprintf(verb, []ConnectLink{link}))
	}
	for _, text := range shown {
		if strings.Contains(text, principalTestSecret) || strings.Contains(text, fmt.Sprintf("%x", principalTestSecret)) {
			t.Errorf("shows the link: %s", text)
		}
	}
	if !strings.Contains(link.String(), "2026-12-23") || !strings.Contains(logged.String(), "2026-12-23") {
		t.Errorf("the expiry is missing: %s, %s", link, logged.String())
	}
	// The application still sends the link on as it likes.
	if encoded, err := json.Marshal(link); err != nil || !strings.Contains(string(encoded), principalTestURL) {
		t.Errorf("JSON %s, %v", encoded, err)
	}
}

func TestAnUnreadableAnswerIsAnErrorThatDoesntShowIt(t *testing.T) {
	bodies := map[string][]string{
		"ConnectLink": {principalTestLink[:len(principalTestLink)-1], principalTestURL, `{"url":"` + principalTestURL + `"}`, `{"url":"` + principalTestURL + `","expires_at":"` + principalTestSecret + `"}`,
			`{"url":["` + principalTestURL + `"],"expires_at":"2026-12-23T18:15:00Z"}`, `{"url":"","expires_at":"2026-12-23T18:15:00Z"}`, `null`},
		"Accounts.List":   {`{`, `{}`, `{"accounts":["x"]}`, `{"accounts":[{"connected_account_id":"a","provider":"github","state":"active","connected_at":null}]}`},
		"Accounts.Revoke": {`{`, `{}`, `{"state":"active"}`, `[]`},
	}
	for name, call := range principalCalls {
		for _, body := range bodies[name] {
			gateway := newPrincipalGateway(t, http.StatusOK, body)
			err := call(context.Background(), gateway.Principal("u_sam"))
			var unreadable *CredentialBrokerError
			if !errors.As(err, &unreadable) || unreadable.Code != "invalid_response" {
				t.Errorf("%s, %s: %v", name, body, err)
			}
			if shown := fmt.Sprintf("%v %+v %#v", err, err, err); strings.Contains(shown, principalTestSecret) {
				t.Errorf("%s: shows the link: %s", name, shown)
			}
		}
	}
}

func TestPrincipalCallsStopForTheCallersContext(t *testing.T) {
	gateway := newPrincipalGateway(t, http.StatusOK, `{}`)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for name, call := range principalCalls {
		if err := call(ctx, gateway.Principal("u_sam")); !errors.Is(err, context.Canceled) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestPrincipalCallsSendOnlyADeploymentTheCallerChose(t *testing.T) {
	t.Setenv(envDeploymentID, "ambient-deployment")
	for name, call := range principalCalls {
		gateway := newPrincipalGateway(t, http.StatusBadRequest, `{}`)
		_ = call(context.Background(), gateway.Principal("u_sam"))
		if got := gateway.sent[0].header.Get("X-DEPLOYMENT-ID"); got != "" {
			t.Errorf("%s sent the deployment this code runs in: %q", name, got)
		}

		chosen, err := NewClient(gateway.gatewayURL.String(), WithAPIKey("agnt5_sk_test"), WithClientDeploymentID("chosen-deployment"))
		if err != nil {
			t.Fatal(err)
		}
		_ = call(context.Background(), chosen.Principal("u_sam"))
		if got := gateway.sent[1].header.Get("X-DEPLOYMENT-ID"); got != "chosen-deployment" {
			t.Errorf("%s sent deployment %q, want the client's own", name, got)
		}
	}
}
