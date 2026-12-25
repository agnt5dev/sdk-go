package agnt5

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"
)

var (
	// ErrUserIDRequired means a principal's user id is empty after trimming.
	ErrUserIDRequired = errors.New("agnt5: user id is required")
	// ErrConnectLink means a connect link can't be made. The
	// *CredentialBrokerError it matches says why in ConnectLink.
	ErrConnectLink = errors.New("agnt5: connect link refused")
	// ErrConnectedAccountNotFound means a person has no connected account with
	// an id.
	ErrConnectedAccountNotFound = errors.New("agnt5: connected account not found")
)

// The API's codes that the SDK gives a meaning of its own.
const (
	codeConnectLinkRefused           = "CONNECT_LINK_REFUSED"
	codeInsufficientScopes           = "INSUFFICIENT_SCOPES"
	codeConnectedAccountsUnsupported = "CONNECTED_ACCOUNTS_NOT_ENABLED"
	codeConnectedAccountNotFound     = "CONNECTED_ACCOUNT_NOT_FOUND"
)

// CredentialBrokerError is a refused call on a principal's handle (preview).
// Match it with errors.As.
type CredentialBrokerError struct {
	// Code is what went wrong, as a stable name, such as "scope_required" for
	// an API key without the accounts scope.
	Code string
	// Retryable reports whether the same request can succeed later, with no
	// risk of doing its work twice.
	Retryable bool
	// Provider is the provider a connect link was refused for.
	Provider string
	// ConnectLink is why a connect link was refused, for ErrConnectLink.
	ConnectLink ConnectLinkProblem
	// ConnectedAccountID is the id that names no account, for
	// ErrConnectedAccountNotFound.
	ConnectedAccountID string
	// Cause is the gateway's answer, as a *ClientError. It is nil for an
	// answer that can't be read.
	Cause error

	message string
}

func (e *CredentialBrokerError) Error() string {
	if e == nil {
		return "agnt5: connected account error"
	}
	if e.message == "" {
		return "agnt5: connected account error: " + e.Code
	}
	return "agnt5: " + e.message
}

func (e *CredentialBrokerError) Unwrap() error { return e.Cause }

// Is matches the sentinel for the error's Code.
func (e *CredentialBrokerError) Is(target error) bool {
	if e == nil {
		return false
	}
	return target == ErrConnectLink && e.Code == codeConnectLinkRefused ||
		target == ErrConnectedAccountNotFound && e.Code == notFoundCode
}

// notFoundCode is the Code of every ErrConnectedAccountNotFound, as in the
// other SDKs.
const notFoundCode = "connected_account_not_found"

// ConnectLinkProblem is why a connect link can't be made. A newer runtime can
// answer other values.
type ConnectLinkProblem string

const (
	// ConnectLinkNoOAuthApp means the project has no OAuth app for the provider.
	ConnectLinkNoOAuthApp ConnectLinkProblem = "no_oauth_app"
	// ConnectLinkReturnToNotAllowed means the return address isn't on one of
	// the environment's allowed redirect hosts.
	ConnectLinkReturnToNotAllowed ConnectLinkProblem = "return_to_not_allowed"
	// ConnectLinkProviderNotSupported means AGNT5 doesn't have the provider, or
	// your users can't connect it.
	ConnectLinkProviderNotSupported ConnectLinkProblem = "provider_not_supported"
)

// ConnectLink is a one-time link where one person connects their account.
//
// Printing it with fmt or log/slog hides the URL. json.Marshal doesn't.
type ConnectLink struct {
	// URL is where to send the person. Whoever opens it connects their account
	// as this person, so give it to them alone, and don't log it.
	URL string
	// ExpiresAt is when the link stops working.
	ExpiresAt time.Time
}

// Format prints the link with its URL redacted.
func (l ConnectLink) Format(f fmt.State, verb rune) {
	type plain ConnectLink
	l.URL = redactSecret(l.URL)
	formatRedacted(f, verb, "agnt5.ConnectLink", plain(l))
}

// String returns the link with its URL redacted.
func (l ConnectLink) String() string { return fmt.Sprintf("%+v", l) }

// GoString returns the link with its URL redacted.
func (l ConnectLink) GoString() string { return fmt.Sprintf("%#v", l) }

// LogValue logs the link with its URL redacted, also by slog's JSON handler.
func (l ConnectLink) LogValue() slog.Value {
	return slog.GroupValue(slog.String("URL", redactSecret(l.URL)), slog.Time("ExpiresAt", l.ExpiresAt))
}

// ConnectedAccountState is whether agents can use a connected account. A newer
// runtime can answer other values.
type ConnectedAccountState string

const (
	ConnectedAccountStatePending        ConnectedAccountState = "pending"
	ConnectedAccountStateActive         ConnectedAccountState = "active"
	ConnectedAccountStateNeedsReconnect ConnectedAccountState = "needs_reconnect"
	ConnectedAccountStateRevoked        ConnectedAccountState = "revoked"
)

// Why a connected account can't be used.
const (
	// ReasonNotConnected: the person has connected no account.
	ReasonNotConnected = "not_connected"
	// ReasonAccessRemoved: the provider no longer accepts the account. The
	// person has to connect it again.
	ReasonAccessRemoved = "access_removed"
	// ReasonAccessLost: AGNT5 can no longer renew the account. The person has to
	// connect it again.
	ReasonAccessLost = "access_lost"
	// ReasonPermissionMissing: the account lacks a scope an agent declares, which
	// connecting again can add.
	ReasonPermissionMissing = "permission_missing"
	// ReasonRevoked: your backend disconnected the account.
	ReasonRevoked = "revoked"
	// ReasonSetupBroken: your own OAuth app has to be fixed in Studio first.
	ReasonSetupBroken = "setup_broken"
	// ReasonProviderUnavailable: the provider is down.
	ReasonProviderUnavailable = "provider_unavailable"
	// ReasonAGNT5Unavailable: AGNT5 is down.
	ReasonAGNT5Unavailable = "agnt5_unavailable"
)

// ConnectedAccountInfo is an account a person connected. It never holds a
// token or a key.
type ConnectedAccountInfo struct {
	// ConnectedAccountID is the connected account's id. Connecting again keeps
	// it.
	ConnectedAccountID string
	// Provider is the provider, such as "github".
	Provider string
	// State is whether agents can use it.
	State ConnectedAccountState
	// Scopes are the scopes the person granted; empty for a pasted key.
	Scopes []string
	// ProviderAccountID is what the account is known by at the provider, such
	// as a GitHub login; empty when the provider didn't say.
	ProviderAccountID string
	// ConnectedAt is when the person last connected it.
	ConnectedAt time.Time
	// Reason is why it can't be used now, such as ReasonAccessRemoved, or
	// empty. An active account can have one: with ReasonPermissionMissing it
	// still works for agents that need less. A newer runtime can answer others.
	Reason string
	// ReasonSince is when that began; zero when Reason is empty.
	ReasonSince time.Time
	// MissingScopes are the scopes your agents need and the person hasn't
	// granted, for ReasonPermissionMissing.
	MissingScopes []string
}

// PrincipalProxy is one of your users (preview). Get it from Client.Principal.
type PrincipalProxy struct {
	client *Client
	userID string
}

// Principal names one of your users, by your own id for them (preview). It
// sends nothing. Every method on the handle returns ErrUserIDRequired when
// userID is empty after trimming, and needs an API key with the accounts scope.
func (c *Client) Principal(userID string) *PrincipalProxy {
	return &PrincipalProxy{client: c, userID: strings.TrimSpace(userID)}
}

type connectLinkConfig struct {
	returnTo *string
}

// ConnectLinkOption configures ConnectLink.
type ConnectLinkOption func(*connectLinkConfig)

// WithConnectLinkReturnTo sets where the link's page sends the person
// afterwards: an https address on one of the environment's allowed redirect
// hosts. Without it they end on a page that says the account is connected.
func WithConnectLinkReturnTo(url string) ConnectLinkOption {
	return func(config *connectLinkConfig) {
		config.returnTo = &url
	}
}

// ConnectLink makes a link where the person connects their account at
// provider, such as "github". The page behind it asks for their consent or for
// a key, whichever the provider uses. Each call makes a new link, so calling
// again after a failure is safe.
//
// The error matches ErrConnectLink when the link can't be made. Any other
// refusal is a *CredentialBrokerError.
func (p *PrincipalProxy) ConnectLink(ctx context.Context, provider string, opts ...ConnectLinkOption) (ConnectLink, error) {
	var config connectLinkConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&config)
		}
	}
	body := struct {
		Provider string  `json:"provider"`
		ReturnTo *string `json:"return_to,omitempty"`
	}{provider, config.returnTo}
	var answer struct {
		URL       string    `json:"url"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	const what = "the connect link"
	if err := p.do(ctx, http.MethodPost, "connect-links", what, body, &answer); err != nil {
		return ConnectLink{}, err
	}
	if answer.URL == "" || answer.ExpiresAt.IsZero() {
		return ConnectLink{}, unreadableAnswer(what)
	}
	return ConnectLink(answer), nil
}

// Accounts returns the accounts the person connected. It sends nothing.
func (p *PrincipalProxy) Accounts() *PrincipalAccounts {
	return &PrincipalAccounts{principal: p}
}

// PrincipalAccounts is the accounts a person connected (preview).
type PrincipalAccounts struct {
	principal *PrincipalProxy
}

// List returns the person's connected accounts, with no token or key.
//
// The accounts in use come first, then revoked ones, newest first, at most 100
// in all. A person has one account in use for each provider, so only old
// revoked ones can be left out. A refusal is a *CredentialBrokerError.
func (a *PrincipalAccounts) List(ctx context.Context) ([]ConnectedAccountInfo, error) {
	var answer struct {
		Accounts []struct {
			ConnectedAccountID string                `json:"connected_account_id"`
			Provider           string                `json:"provider"`
			State              ConnectedAccountState `json:"state"`
			Scopes             []string              `json:"scopes"`
			ProviderAccountID  string                `json:"provider_account_id"`
			ConnectedAt        time.Time             `json:"connected_at"`
			Reason             string                `json:"reason"`
			ReasonSince        time.Time             `json:"reason_since"`
			MissingScopes      []string              `json:"missing_scopes"`
		} `json:"accounts"`
	}
	const what = "the list of connected accounts"
	if err := a.principal.do(ctx, http.MethodGet, "accounts", what, nil, &answer); err != nil {
		return nil, err
	}
	if answer.Accounts == nil {
		return nil, unreadableAnswer(what)
	}
	accounts := make([]ConnectedAccountInfo, 0, len(answer.Accounts))
	for _, account := range answer.Accounts {
		if account.ConnectedAccountID == "" || account.Provider == "" || account.State == "" || account.ConnectedAt.IsZero() {
			return nil, unreadableAnswer(what)
		}
		accounts = append(accounts, ConnectedAccountInfo(account))
	}
	return accounts, nil
}

// Revoke disconnects one of the person's accounts, by its id from List.
//
// AGNT5 stops using the account within 30 seconds, in runs under way too,
// deletes its copy of the token and asks the provider to revoke it. A key the
// person pasted keeps working at its provider until they delete it there.
// Revoking a revoked account changes nothing, and connecting again makes a new
// account with a new id.
//
// The error matches ErrConnectedAccountNotFound when the person has no
// connected account with this id. Any other refusal is a
// *CredentialBrokerError.
func (a *PrincipalAccounts) Revoke(ctx context.Context, connectedAccountID string) error {
	const what = "revoking the connected account"
	id := strings.TrimSpace(connectedAccountID)
	if id == "" && a.principal.userID != "" {
		return &CredentialBrokerError{Code: notFoundCode, message: "a connected account's id is required"}
	}
	var answer struct {
		State ConnectedAccountState `json:"state"`
	}
	err := a.principal.do(ctx, http.MethodDelete, "accounts/"+escapePathSegment(id), what, nil, &answer)
	var refused *CredentialBrokerError
	if errors.As(err, &refused) && refused.Code == notFoundCode {
		refused.ConnectedAccountID = id
	}
	if err == nil && answer.State != ConnectedAccountStateRevoked {
		return unreadableAnswer(what)
	}
	return err
}

// do makes one call on the principal and reads its answer into answer. what
// names the call in errors.
func (p *PrincipalProxy) do(ctx context.Context, method, resource, what string, body, answer any) error {
	if p.userID == "" {
		return ErrUserIDRequired
	}
	path := []string{"v1", "principals", escapePathSegment(p.userID), resource}
	headers := p.client.requestHeaders("", "", "", nil)
	if p.client.ambientDeployment {
		// A person's accounts belong to the key's environment, not to the
		// deployment this code runs in.
		headers.Del("X-DEPLOYMENT-ID")
	}
	status, raw, endpoint, err := p.client.doJSON(ctx, method, path, body, headers, 0)
	if err != nil {
		return err
	}
	if status < http.StatusOK || status >= http.StatusMultipleChoices {
		return principalRefusal(&ClientError{Method: method, URL: endpoint, StatusCode: status, Body: string(raw)}, what)
	}
	if json.Unmarshal(raw, answer) != nil {
		// The parser's error can quote the answer, and with it the link, so it
		// isn't kept as the cause.
		return unreadableAnswer(what)
	}
	return nil
}

// escapePathSegment encodes text as one segment of a path. url.PathEscape
// leaves "." and "..", which joining the path would drop as dot segments.
func escapePathSegment(text string) string {
	if text == "." || text == ".." {
		return strings.ReplaceAll(text, ".", "%2E")
	}
	return url.PathEscape(text)
}

func unreadableAnswer(what string) error {
	return &CredentialBrokerError{Code: "invalid_response", message: "the gateway's answer to " + what + " can't be read"}
}

func principalRefusal(answer *ClientError, what string) error {
	fields := decodeJSONMapOrEmpty([]byte(answer.Body))
	text := func(name string) string {
		value, _ := fields[name].(string)
		return value
	}
	refusal := &CredentialBrokerError{Code: text("error_code"), Cause: answer}
	said := text("error")
	switch refusal.Code {
	case codeConnectLinkRefused:
		refusal.Provider = text("provider")
		refusal.ConnectLink = ConnectLinkProblem(text("reason"))
	case codeConnectedAccountNotFound:
		refusal.Code = notFoundCode
	case codeInsufficientScopes:
		refusal.Code = "scope_required"
		refusal.message = "this API key can't make connect links, or list or revoke connected accounts; use a key with the `accounts` scope"
		return refusal
	case "":
		refusal.Code = fmt.Sprintf("http_%d", answer.StatusCode)
		if answer.StatusCode == http.StatusNotFound {
			// The gateway names every refusal of these routes, so a bare 404 is
			// from one older than they are.
			refusal.Code = codeConnectedAccountsUnsupported
			said = firstNonEmpty(said, "it doesn't serve connected accounts")
		}
	}
	refusal.Retryable = answer.StatusCode >= http.StatusInternalServerError || answer.StatusCode == http.StatusTooManyRequests
	refusal.message = fmt.Sprintf("the gateway refused %s with HTTP %d", what, answer.StatusCode)
	if said != "" {
		refusal.message += ": " + said
	}
	return refusal
}
