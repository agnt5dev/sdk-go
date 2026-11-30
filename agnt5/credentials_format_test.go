package agnt5

import (
	"fmt"
	"strings"
	"testing"
)

const testSecret = "sk-test-SECRETVALUE"

// printedForms is every way fmt can show v: the verbs logs and errors use,
// plus String and GoString when v has them.
func printedForms(v any) map[string]string {
	forms := map[string]string{
		"%v":  fmt.Sprintf("%v", v),
		"%+v": fmt.Sprintf("%+v", v),
		"%#v": fmt.Sprintf("%#v", v),
		"%s":  fmt.Sprintf("%s", v),
		"%q":  fmt.Sprintf("%q", v),
	}
	if s, ok := v.(fmt.Stringer); ok {
		forms["String()"] = s.String()
	}
	if s, ok := v.(fmt.GoStringer); ok {
		forms["GoString()"] = s.GoString()
	}
	return forms
}

func assertSecretHidden(t *testing.T, name string, v any) {
	t.Helper()
	for verb, shown := range printedForms(v) {
		if strings.Contains(shown, testSecret) {
			t.Errorf("%s printed with %s shows a secret: %s", name, verb, shown)
		}
	}
}

func TestExportedCredentialTypesPrintRedacted(t *testing.T) {
	client, err := NewClient("https://gw.test", WithAPIKey("agnt5_sk_"+testSecret))
	if err != nil {
		t.Fatal(err)
	}
	openai := OpenAIConfig{APIKey: testSecret, Model: "gpt", Headers: map[string]string{"Authorization": testSecret}}
	anthropic := AnthropicConfig{APIKey: testSecret, Model: "claude"}
	google := GoogleConfig{APIKey: testSecret, Model: "gemini"}
	azure := AzureOpenAIConfig{APIKey: testSecret, Endpoint: "https://x.test", Deployment: "d"}
	server := ServerConfig{Name: "github", Transport: TransportTypeStdio, Command: "npx", Env: map[string]string{"GITHUB_TOKEN": testSecret}}
	values := map[string]any{
		"OpenAIConfig":       openai,
		"*OpenAIConfig":      &openai,
		"AnthropicConfig":    anthropic,
		"*AnthropicConfig":   &anthropic,
		"GoogleConfig":       google,
		"*GoogleConfig":      &google,
		"AzureOpenAIConfig":  azure,
		"*AzureOpenAIConfig": &azure,
		"ServerConfig":       server,
		"*ServerConfig":      &server,
		"OpenAIModel":        NewOpenAIModel(openai),
		"AzureOpenAIModel":   NewAzureOpenAIModel(azure),
		"AnthropicModel":     NewAnthropicModel(anthropic),
		"GoogleModel":        NewGoogleModel(google),
		"HTTPSandbox":        NewHTTPSandbox("https://sandbox.test", testSecret),
		"SSEMCPTransport":    NewSSEMCPTransport("https://mcp.test", map[string]string{"Authorization": "Bearer " + testSecret}),
		"Client":             client,
		// A user's own struct that embeds a config by value.
		"nested": struct{ Model GoogleConfig }{google},
	}
	for name, v := range values {
		assertSecretHidden(t, name, v)
	}

	// Names stay visible so a config can still be debugged.
	if shown := fmt.Sprintf("%+v", server); !strings.Contains(shown, "GITHUB_TOKEN") || !strings.Contains(shown, "npx") {
		t.Errorf("ServerConfig lost non-secret detail: %s", shown)
	}
	if shown := fmt.Sprintf("%+v", openai); !strings.Contains(shown, "Authorization") || !strings.Contains(shown, "Model:gpt") || !strings.Contains(shown, "<redacted>") {
		t.Errorf("OpenAIConfig lost non-secret detail: %s", shown)
	}
	// An empty key prints as empty, so a missing key is still visible.
	if shown := fmt.Sprintf("%+v", GoogleConfig{Model: "gemini"}); !strings.Contains(shown, "APIKey: ") || strings.Contains(shown, "<redacted>") {
		t.Errorf("empty APIKey shown as %s", shown)
	}
	if shown := fmt.Sprintf("%#v", google); !strings.HasPrefix(shown, "agnt5.GoogleConfig{") {
		t.Errorf("%%#v type name = %s", shown)
	}
}

func TestExportedCredentialTypesImplementRedactingPrinters(t *testing.T) {
	for name, v := range map[string]any{
		"OpenAIConfig":      OpenAIConfig{},
		"AnthropicConfig":   AnthropicConfig{},
		"GoogleConfig":      GoogleConfig{},
		"AzureOpenAIConfig": AzureOpenAIConfig{},
		"ServerConfig":      ServerConfig{},
		"*HTTPSandbox":      &HTTPSandbox{},
		"*SSEMCPTransport":  &SSEMCPTransport{},
		"*Client":           &Client{},
	} {
		if _, ok := v.(fmt.Formatter); !ok {
			t.Errorf("%s does not implement fmt.Formatter", name)
		}
		if _, ok := v.(fmt.Stringer); !ok {
			t.Errorf("%s does not implement fmt.Stringer", name)
		}
		if _, ok := v.(fmt.GoStringer); !ok {
			t.Errorf("%s does not implement fmt.GoStringer", name)
		}
	}
}

func TestWorkerCredentialTypesPrintRedacted(t *testing.T) {
	credential := externalWorkerCredential{inline: testSecret, file: "/keys/agnt5"}
	bootstrap := externalWorkerBootstrapConfig{credential: credential, environment: "production"}
	identity := &externalWorkerIdentity{WorkerID: "w1", WorkloadToken: testSecret, PrivateKeyPEM: testSecret}
	session := &externalWorkerSession{config: bootstrap, token: testSecret, identity: identity}
	hosted := newHostedWorkloadTokenSource(hostedWorkloadConfig{tokenFile: "/var/run/token"}, nil)
	hosted.token = testSecret
	for name, v := range map[string]any{
		"externalWorkerCredential":      credential,
		"externalWorkerBootstrapConfig": bootstrap,
		"externalWorkerIdentity":        identity,
		"externalWorkerIdentityValue":   *identity,
		"externalWorkerTokenRefresh":    externalWorkerTokenRefresh{WorkloadToken: testSecret},
		"externalWorkerTokenResponse":   externalWorkerTokenResponse{WorkloadToken: testSecret},
		"externalWorkerSession":         session,
		"hostedWorkloadTokenSource":     hosted,
	} {
		assertSecretHidden(t, name, v)
	}
	if shown := fmt.Sprintf("%+v", credential); !strings.Contains(shown, "/keys/agnt5") {
		t.Errorf("credential file path hidden: %s", shown)
	}
}

func TestGoogleModelStillSendsTheRealKeyAfterPrinting(t *testing.T) {
	// Printing works on a copy; the model must keep its real key.
	model := NewGoogleModel(GoogleConfig{APIKey: testSecret})
	_ = fmt.Sprintf("%+v %#v", model, model.config)
	if model.config.APIKey != testSecret {
		t.Fatalf("printing changed the key to %q", model.config.APIKey)
	}
}
