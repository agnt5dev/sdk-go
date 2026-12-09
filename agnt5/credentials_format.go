package agnt5

import (
	"fmt"
	"io"
	"net/http"
	"strings"
)

// Config, model and client types are printed with %v and %+v in logs, panics
// and error messages, and fmt would print API keys, tokens and private keys
// with them. Each type that holds one implements fmt.Formatter, printing a
// copy with every secret replaced by redactedValue and every other field as
// usual. The fields keep their types, so code that reads them is unchanged.
//
// A type that holds a secret-bearing struct in an unexported field needs its
// own Formatter too: fmt does not call methods on unexported fields.

const redactedValue = "<redacted>"

// redactSecret hides a non-empty secret. An empty one stays empty, so a
// missing key is still visible when debugging configuration.
func redactSecret(secret string) string {
	if secret == "" {
		return ""
	}
	return redactedValue
}

// redactMapValues keeps the names of environment variables and headers
// visible and hides their values.
func redactMapValues(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}
	redacted := make(map[string]string, len(values))
	for name, value := range values {
		redacted[name] = redactSecret(value)
	}
	return redacted
}

// formatRedacted prints v, a copy whose secrets are already replaced, with
// the verb and flags fmt passed to a Format method. v is usually a
// method-less copy of the type, so %#v would name that copy's type; typeName
// is shown instead.
func formatRedacted(f fmt.State, verb rune, typeName string, v any) {
	text := fmt.Sprintf(fmt.FormatString(f, verb), v)
	if verb == 'v' && f.Flag('#') {
		if brace := strings.IndexByte(text, '{'); brace >= 0 {
			text = typeName + text[brace:]
		}
	}
	_, _ = io.WriteString(f, text)
}

func (c OpenAIConfig) redacted() OpenAIConfig {
	c.APIKey = redactSecret(c.APIKey)
	// Extra headers often carry credentials (Authorization, api-key).
	c.Headers = redactMapValues(c.Headers)
	return c
}

// Format prints the config with APIKey and header values redacted.
func (c OpenAIConfig) Format(f fmt.State, verb rune) {
	type plain OpenAIConfig
	formatRedacted(f, verb, "agnt5.OpenAIConfig", plain(c.redacted()))
}

// String returns the config with APIKey and header values redacted.
func (c OpenAIConfig) String() string { return fmt.Sprintf("%+v", c) }

// GoString returns the config with APIKey and header values redacted.
func (c OpenAIConfig) GoString() string { return fmt.Sprintf("%#v", c) }

// Format prints the model with its API key and header values redacted.
func (m OpenAIModel) Format(f fmt.State, verb rune) {
	type plain OpenAIModel
	m.config = m.config.redacted()
	formatRedacted(f, verb, "agnt5.OpenAIModel", plain(m))
}

// String returns the model with its API key and header values redacted.
func (m OpenAIModel) String() string { return fmt.Sprintf("%+v", m) }

// GoString returns the model with its API key and header values redacted.
func (m OpenAIModel) GoString() string { return fmt.Sprintf("%#v", m) }

func (c AnthropicConfig) redacted() AnthropicConfig {
	c.APIKey = redactSecret(c.APIKey)
	return c
}

// Format prints the config with APIKey redacted.
func (c AnthropicConfig) Format(f fmt.State, verb rune) {
	type plain AnthropicConfig
	formatRedacted(f, verb, "agnt5.AnthropicConfig", plain(c.redacted()))
}

// String returns the config with APIKey redacted.
func (c AnthropicConfig) String() string { return fmt.Sprintf("%+v", c) }

// GoString returns the config with APIKey redacted.
func (c AnthropicConfig) GoString() string { return fmt.Sprintf("%#v", c) }

// Format prints the model with its API key redacted.
func (m AnthropicModel) Format(f fmt.State, verb rune) {
	type plain AnthropicModel
	m.config = m.config.redacted()
	formatRedacted(f, verb, "agnt5.AnthropicModel", plain(m))
}

// String returns the model with its API key redacted.
func (m AnthropicModel) String() string { return fmt.Sprintf("%+v", m) }

// GoString returns the model with its API key redacted.
func (m AnthropicModel) GoString() string { return fmt.Sprintf("%#v", m) }

func (c GoogleConfig) redacted() GoogleConfig {
	c.APIKey = redactSecret(c.APIKey)
	return c
}

// Format prints the config with APIKey redacted.
func (c GoogleConfig) Format(f fmt.State, verb rune) {
	type plain GoogleConfig
	formatRedacted(f, verb, "agnt5.GoogleConfig", plain(c.redacted()))
}

// String returns the config with APIKey redacted.
func (c GoogleConfig) String() string { return fmt.Sprintf("%+v", c) }

// GoString returns the config with APIKey redacted.
func (c GoogleConfig) GoString() string { return fmt.Sprintf("%#v", c) }

// Format prints the model with its API key redacted.
func (m GoogleModel) Format(f fmt.State, verb rune) {
	type plain GoogleModel
	m.config = m.config.redacted()
	formatRedacted(f, verb, "agnt5.GoogleModel", plain(m))
}

// String returns the model with its API key redacted.
func (m GoogleModel) String() string { return fmt.Sprintf("%+v", m) }

// GoString returns the model with its API key redacted.
func (m GoogleModel) GoString() string { return fmt.Sprintf("%#v", m) }

// Format prints the config with APIKey redacted.
func (c AzureOpenAIConfig) Format(f fmt.State, verb rune) {
	type plain AzureOpenAIConfig
	c.APIKey = redactSecret(c.APIKey)
	formatRedacted(f, verb, "agnt5.AzureOpenAIConfig", plain(c))
}

// String returns the config with APIKey redacted.
func (c AzureOpenAIConfig) String() string { return fmt.Sprintf("%+v", c) }

// GoString returns the config with APIKey redacted.
func (c AzureOpenAIConfig) GoString() string { return fmt.Sprintf("%#v", c) }

// Format prints the config with environment variable values redacted; their
// names stay visible.
func (c ServerConfig) Format(f fmt.State, verb rune) {
	type plain ServerConfig
	c.Env = redactMapValues(c.Env)
	formatRedacted(f, verb, "agnt5.ServerConfig", plain(c))
}

// String returns the config with environment variable values redacted.
func (c ServerConfig) String() string { return fmt.Sprintf("%+v", c) }

// GoString returns the config with environment variable values redacted.
func (c ServerConfig) GoString() string { return fmt.Sprintf("%#v", c) }

// Format prints the sandbox with APIKey redacted.
func (s HTTPSandbox) Format(f fmt.State, verb rune) {
	type plain HTTPSandbox
	s.APIKey = redactSecret(s.APIKey)
	formatRedacted(f, verb, "agnt5.HTTPSandbox", plain(s))
}

// String returns the sandbox with APIKey redacted.
func (s HTTPSandbox) String() string { return fmt.Sprintf("%+v", s) }

// GoString returns the sandbox with APIKey redacted.
func (s HTTPSandbox) GoString() string { return fmt.Sprintf("%#v", s) }

// Format prints the transport's endpoint and headers, with header values
// redacted. Connection state guarded by the transport's lock is left out.
func (t *SSEMCPTransport) Format(f fmt.State, verb rune) {
	type plain struct {
		Endpoint   string
		Headers    map[string]string
		HTTPClient *http.Client
	}
	formatRedacted(f, verb, "agnt5.SSEMCPTransport", plain{Endpoint: t.Endpoint, Headers: redactMapValues(t.Headers), HTTPClient: t.HTTPClient})
}

// String returns the transport with header values redacted.
func (t *SSEMCPTransport) String() string { return fmt.Sprintf("%+v", t) }

// GoString returns the transport with header values redacted.
func (t *SSEMCPTransport) GoString() string { return fmt.Sprintf("%#v", t) }

// Format prints the client with its API key redacted.
func (c Client) Format(f fmt.State, verb rune) {
	type plain Client
	c.apiKey = redactSecret(c.apiKey)
	formatRedacted(f, verb, "agnt5.Client", plain(c))
}

// String returns the client with its API key redacted.
func (c Client) String() string { return fmt.Sprintf("%+v", c) }

// GoString returns the client with its API key redacted.
func (c Client) GoString() string { return fmt.Sprintf("%#v", c) }

// Worker bootstrap types hold the service key, workload tokens and the
// worker's private key. They are internal, but are still printed in debug
// output and error messages.

func (c externalWorkerCredential) redacted() externalWorkerCredential {
	c.inline = redactSecret(c.inline)
	return c
}

func (c externalWorkerCredential) Format(f fmt.State, verb rune) {
	type plain externalWorkerCredential
	formatRedacted(f, verb, "agnt5.externalWorkerCredential", plain(c.redacted()))
}

func (c externalWorkerBootstrapConfig) Format(f fmt.State, verb rune) {
	type plain externalWorkerBootstrapConfig
	c.credential = c.credential.redacted()
	formatRedacted(f, verb, "agnt5.externalWorkerBootstrapConfig", plain(c))
}

func (i externalWorkerIdentity) Format(f fmt.State, verb rune) {
	type plain externalWorkerIdentity
	i.WorkloadToken = redactSecret(i.WorkloadToken)
	i.PrivateKeyPEM = redactSecret(i.PrivateKeyPEM)
	formatRedacted(f, verb, "agnt5.externalWorkerIdentity", plain(i))
}

func (r externalWorkerTokenRefresh) Format(f fmt.State, verb rune) {
	type plain externalWorkerTokenRefresh
	r.WorkloadToken = redactSecret(r.WorkloadToken)
	formatRedacted(f, verb, "agnt5.externalWorkerTokenRefresh", plain(r))
}

func (r externalWorkerTokenResponse) Format(f fmt.State, verb rune) {
	type plain externalWorkerTokenResponse
	r.WorkloadToken = redactSecret(r.WorkloadToken)
	formatRedacted(f, verb, "agnt5.externalWorkerTokenResponse", plain(r))
}

// Format prints the session's configuration and connection. The token and
// identity, guarded by the session's lock, are left out.
func (s *externalWorkerSession) Format(f fmt.State, verb rune) {
	type plain struct {
		config     externalWorkerBootstrapConfig
		connection externalWorkerConnection
	}
	// fmt does not call Format on unexported fields, so redact the nested
	// config's credential here.
	config := s.config
	config.credential = config.credential.redacted()
	formatRedacted(f, verb, "agnt5.externalWorkerSession", plain{config: config, connection: s.connection})
}

// Format prints the token source's configuration. The token, guarded by the
// source's lock, is left out.
func (s *hostedWorkloadTokenSource) Format(f fmt.State, verb rune) {
	type plain struct{ config hostedWorkloadConfig }
	formatRedacted(f, verb, "agnt5.hostedWorkloadTokenSource", plain{config: s.config})
}
