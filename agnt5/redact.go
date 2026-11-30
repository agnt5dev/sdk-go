package agnt5

import (
	"errors"
	"net/url"
	"strings"
)

// credentialQueryParams are query parameters that carry credentials in some
// provider APIs. The list matches sdk-core, so every SDK hides the same ones.
var credentialQueryParams = []string{"key", "api_key", "apikey", "api-key", "access_token"}

// redactURLCredentials replaces the values of credential query parameters in
// raw with REDACTED, keeping every other part of the URL as it was.
//
// Go's HTTP client prints the request URL in its errors, and those errors end
// up in run failure events, spans and logs. Providers should send credentials
// in headers; this is a backstop for any URL that still carries one.
func redactURLCredentials(raw string) string {
	start := strings.IndexByte(raw, '?')
	if start < 0 {
		return raw
	}
	end := len(raw)
	if hash := strings.IndexByte(raw[start:], '#'); hash >= 0 {
		end = start + hash
	}
	pairs := strings.Split(raw[start+1:end], "&")
	changed := false
	for i, pair := range pairs {
		name, _, hasValue := strings.Cut(pair, "=")
		if !hasValue || !isCredentialQueryParam(name) {
			continue
		}
		pairs[i] = name + "=REDACTED"
		changed = true
	}
	if !changed {
		return raw
	}
	return raw[:start+1] + strings.Join(pairs, "&") + raw[end:]
}

func isCredentialQueryParam(name string) bool {
	if unescaped, err := url.QueryUnescape(name); err == nil {
		name = unescaped
	}
	for _, param := range credentialQueryParams {
		if strings.EqualFold(name, param) {
			return true
		}
	}
	return false
}

// redactURLError hides credential query values in the URL of a *url.Error
// that err wraps, and returns err. The error keeps its type and chain, so
// errors.As and timeout checks still work.
func redactURLError(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		urlErr.URL = redactURLCredentials(urlErr.URL)
	}
	return err
}
