package agnt5

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

const testGoogleKey = "AIzaTESTSECRETKEY123"

// closedLocalURL returns an http URL on a local port nothing listens on, so a
// request to it fails fast with a connection error that prints the URL.
func closedLocalURL(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	return "http://" + addr
}

func TestGoogleModelKeepsAPIKeyOutOfTransportErrors(t *testing.T) {
	t.Setenv("AGNT5_LM_MAX_RETRIES", "0")
	model := NewGoogleModel(GoogleConfig{BaseURL: closedLocalURL(t), APIKey: testGoogleKey, Model: "gemini-2.5-flash"})
	ctx := context.Background()

	_, generateErr := model.Generate(ctx, GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Content: "hi"}}})
	_, createErr := model.CreateCachedContent(ctx, "gemini-2.5-flash", "", []string{"doc"}, 0)
	deleteErr := model.DeleteCachedContent(ctx, "cachedContents/cache_123")
	for name, err := range map[string]error{"generate": generateErr, "create cache": createErr, "delete cache": deleteErr} {
		if err == nil {
			t.Fatalf("%s: expected a connection error", name)
		}
		if strings.Contains(err.Error(), testGoogleKey) {
			t.Errorf("%s error leaks the API key: %v", name, err)
		}
	}
}

func TestGoogleModelSendsAPIKeyInHeaderOnly(t *testing.T) {
	var seen []*http.Request
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		seen = append(seen, req)
		if req.Method == http.MethodPost && strings.HasSuffix(req.URL.Path, "/cachedContents") {
			return jsonResponse(req, http.StatusOK, `{"name":"cachedContents/cache_123"}`), nil
		}
		return jsonResponse(req, http.StatusOK, `{"candidates":[{"content":{"parts":[{"text":"ok"}]}}]}`), nil
	})}
	model := NewGoogleModel(GoogleConfig{BaseURL: "http://provider.test", APIKey: testGoogleKey, Model: "gemini-2.5-flash", HTTPClient: client})
	ctx := context.Background()
	if _, err := model.Generate(ctx, GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Content: "hi"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := model.CreateCachedContent(ctx, "gemini-2.5-flash", "", []string{"doc"}, 0); err != nil {
		t.Fatal(err)
	}
	if err := model.DeleteCachedContent(ctx, "cachedContents/cache_123"); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 3 {
		t.Fatalf("requests = %d, want 3", len(seen))
	}
	for _, req := range seen {
		if got := req.Header.Get("x-goog-api-key"); got != testGoogleKey {
			t.Errorf("%s %s: x-goog-api-key = %q", req.Method, req.URL.Path, got)
		}
		if strings.Contains(req.URL.String(), testGoogleKey) {
			t.Errorf("%s: API key in URL %s", req.Method, req.URL)
		}
	}
}

func TestRedactURLCredentials(t *testing.T) {
	cases := map[string]string{
		"https://x.test/v1/m:generate?key=SECRET":                       "https://x.test/v1/m:generate?key=REDACTED",
		"https://x.test/p?alt=sse&KEY=SECRET&api_key=SECRET":            "https://x.test/p?alt=sse&KEY=REDACTED&api_key=REDACTED",
		"https://x.test/p?apikey=SECRET&api-key=SECRET&access_token=S1": "https://x.test/p?apikey=REDACTED&api-key=REDACTED&access_token=REDACTED",
		"https://x.test/p?api%5Fkey=SECRET#frag":                        "https://x.test/p?api%5Fkey=REDACTED#frag",
		"https://x.test/p?key":                                          "https://x.test/p?key",
		"https://x.test/p?api-version=2024-02-15":                       "https://x.test/p?api-version=2024-02-15",
		"https://x.test/p":                                              "https://x.test/p",
	}
	for in, want := range cases {
		if got := redactURLCredentials(in); got != want {
			t.Errorf("redactURLCredentials(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestTransportErrorsRedactCredentialQuery(t *testing.T) {
	t.Setenv("AGNT5_LM_MAX_RETRIES", "0")
	ctx := context.Background()
	base := closedLocalURL(t)

	// An OpenAI-compatible endpoint whose path carries a key, as some proxies require.
	openai := NewOpenAIModel(OpenAIConfig{BaseURL: base, Model: "m", Path: "/v1/chat/completions?api_key=" + testGoogleKey})
	_, openaiErr := openai.Generate(ctx, GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Content: "hi"}}})

	sandbox := NewHTTPSandbox(base+"/?access_token="+testGoogleKey, "")
	_, sandboxErr := sandbox.RunCommand(ctx, []string{"ls"})

	sse := NewSSEMCPTransport(base+"/mcp?apikey="+testGoogleKey, nil)
	_, sseErr := sse.Request(ctx, "ping", nil)

	for name, err := range map[string]error{"openai": openaiErr, "sandbox": sandboxErr, "mcp sse": sseErr} {
		if err == nil {
			t.Fatalf("%s: expected a connection error", name)
		}
		if strings.Contains(err.Error(), testGoogleKey) {
			t.Errorf("%s error leaks the credential: %v", name, err)
		}
		var urlErr *url.Error
		if !errors.As(err, &urlErr) {
			t.Errorf("%s: *url.Error no longer reachable through errors.As: %v", name, err)
		}
	}
}

func TestRedactURLErrorRedactsEveryURLErrorInTheChain(t *testing.T) {
	// Only wrappers that build their message lazily can be redacted after the
	// fact; fmt.Errorf fixes its text when called, so it is not used here.
	inner := &url.Error{Op: "Post", URL: "https://inner.test/p?api_key=" + testGoogleKey, Err: errors.New("refused")}
	outer := &url.Error{Op: "Post", URL: "https://outer.test/p?key=" + testGoogleKey, Err: inner}
	joinedInner := &url.Error{Op: "Get", URL: "https://joined.test/?access_token=" + testGoogleKey, Err: errors.New("x")}
	err := redactURLError(&ModelRequestError{Provider: "p", Attempts: 1, Err: errors.Join(outer, joinedInner)})
	if strings.Contains(err.Error(), testGoogleKey) {
		t.Fatalf("nested *url.Error leaks the credential: %v", err)
	}
	for _, e := range []*url.Error{inner, outer, joinedInner} {
		if strings.Contains(e.URL, testGoogleKey) {
			t.Errorf("URL not redacted: %s", e.URL)
		}
	}
}

func TestTransportErrorsRedactURLErrorFromACustomRoundTripper(t *testing.T) {
	t.Setenv("AGNT5_LM_MAX_RETRIES", "0")
	// A RoundTripper that returns its own *url.Error, which the client wraps
	// in another one.
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return nil, &url.Error{Op: "Post", URL: "https://upstream.test/v1?apikey=" + testGoogleKey, Err: errors.New("upstream refused")}
	})}
	model := NewOpenAIModel(OpenAIConfig{BaseURL: "https://proxy.test", Model: "m", Path: "/v1/chat/completions?api_key=" + testGoogleKey, HTTPClient: client})
	_, err := model.Generate(context.Background(), GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Content: "hi"}}})
	if err == nil {
		t.Fatal("expected an error")
	}
	if strings.Contains(err.Error(), testGoogleKey) {
		t.Fatalf("error leaks the credential: %v", err)
	}
}

func TestClientErrorRedactsCredentialQuery(t *testing.T) {
	err := &ClientError{Method: http.MethodGet, URL: "https://gw.test/v1/runs?key=" + testGoogleKey, StatusCode: 500}
	if strings.Contains(err.Error(), testGoogleKey) {
		t.Fatalf("ClientError leaks the credential: %v", err)
	}
}
