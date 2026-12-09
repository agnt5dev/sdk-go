package agnt5

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
)

// keyRecorder is an httptest handler that records the x-goog-api-key of every
// request it gets and answers like the Gemini API.
type keyRecorder struct {
	mu   sync.Mutex
	keys []string
}

func (k *keyRecorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	k.mu.Lock()
	k.keys = append(k.keys, r.Header.Get("x-goog-api-key"))
	k.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/cachedContents"):
		_, _ = w.Write([]byte(`{"name":"cachedContents/cache_123"}`))
	case r.Method == http.MethodDelete:
		_, _ = w.Write([]byte(`{}`))
	default:
		_, _ = w.Write([]byte(`{"candidates":[{"content":{"parts":[{"text":"ok"}]}}]}`))
	}
}

func (k *keyRecorder) seen() []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]string(nil), k.keys...)
}

// redirectTo answers every request with a 307, which keeps the method and
// body, to target plus the request path.
func redirectTo(target string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target+r.URL.Path, http.StatusTemporaryRedirect)
	})
}

// runGoogleCalls makes the three calls that send the key: generation and both
// cache operations.
func runGoogleCalls(t *testing.T, model *GoogleModel) {
	t.Helper()
	ctx := context.Background()
	if _, err := model.Generate(ctx, GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Content: "hi"}}}); err != nil {
		t.Fatalf("generate: %v", err)
	}
	if _, err := model.CreateCachedContent(ctx, "gemini-2.5-flash", "", []string{"doc"}, 0); err != nil {
		t.Fatalf("create cache: %v", err)
	}
	if err := model.DeleteCachedContent(ctx, "cachedContents/cache_123"); err != nil {
		t.Fatalf("delete cache: %v", err)
	}
}

func TestGoogleModelDropsAPIKeyOnCrossOriginRedirect(t *testing.T) {
	t.Setenv("AGNT5_LM_MAX_RETRIES", "0")
	other := &keyRecorder{}
	otherServer := httptest.NewServer(other)
	defer otherServer.Close()
	// Same host, different port: a different origin, though Go's own rule
	// for Authorization would still forward it here.
	origin := httptest.NewServer(redirectTo(otherServer.URL))
	defer origin.Close()

	for name, client := range map[string]*http.Client{
		"default client": nil,
		"caller client":  {},
	} {
		t.Run(name, func(t *testing.T) {
			before := len(other.seen())
			runGoogleCalls(t, NewGoogleModel(GoogleConfig{BaseURL: origin.URL, APIKey: testGoogleKey, Model: "gemini-2.5-flash", HTTPClient: client}))
			got := other.seen()[before:]
			if len(got) != 3 {
				t.Fatalf("other origin got %d requests, want 3", len(got))
			}
			for i, key := range got {
				if key != "" {
					t.Errorf("request %d: other origin received x-goog-api-key %q", i, key)
				}
			}
			if client != nil && client.CheckRedirect != nil {
				t.Error("caller's http.Client was changed")
			}
		})
	}
}

func TestGoogleModelKeepsAPIKeyOnSameOriginRedirect(t *testing.T) {
	t.Setenv("AGNT5_LM_MAX_RETRIES", "0")
	recorder := &keyRecorder{}
	mux := http.NewServeMux()
	mux.Handle("/moved/", http.StripPrefix("/moved", recorder))
	mux.Handle("/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/moved"+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	server := httptest.NewServer(mux)
	defer server.Close()

	runGoogleCalls(t, NewGoogleModel(GoogleConfig{BaseURL: server.URL, APIKey: testGoogleKey, Model: "gemini-2.5-flash"}))
	got := recorder.seen()
	if len(got) != 3 {
		t.Fatalf("redirect target got %d requests, want 3", len(got))
	}
	for i, key := range got {
		if key != testGoogleKey {
			t.Errorf("request %d: x-goog-api-key = %q, want the key", i, key)
		}
	}
}

func TestGoogleModelRunsCallerCheckRedirect(t *testing.T) {
	t.Setenv("AGNT5_LM_MAX_RETRIES", "0")
	other := &keyRecorder{}
	otherServer := httptest.NewServer(other)
	defer otherServer.Close()
	origin := httptest.NewServer(redirectTo(otherServer.URL))
	defer origin.Close()

	var calls int
	var keyAtCheck []string
	client := &http.Client{CheckRedirect: func(req *http.Request, via []*http.Request) error {
		calls++
		keyAtCheck = append(keyAtCheck, req.Header.Get("x-goog-api-key"))
		return nil
	}}
	runGoogleCalls(t, NewGoogleModel(GoogleConfig{BaseURL: origin.URL, APIKey: testGoogleKey, Model: "gemini-2.5-flash", HTTPClient: client}))
	if calls != 3 {
		t.Fatalf("caller CheckRedirect ran %d times, want 3", calls)
	}
	for i, key := range keyAtCheck {
		if key != "" {
			t.Errorf("redirect %d: caller CheckRedirect saw the key", i)
		}
	}
	for i, key := range other.seen() {
		if key != "" {
			t.Errorf("request %d: other origin received the key", i)
		}
	}
}

func TestSameOrigin(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{"https://api.test/v1", "https://api.test/v2?x=1", true},
		{"https://API.test/v1", "https://api.test:443/v1", true},
		{"http://api.test/v1", "http://api.test:80/v1", true},
		{"https://api.test/v1", "http://api.test/v1", false},
		{"https://api.test/v1", "https://api.test:8443/v1", false},
		{"https://api.test/v1", "https://evil.test/v1", false},
		{"https://api.test/v1", "https://sub.api.test/v1", false},
		{"http://[::1]:8080/", "http://[::1]:8080/x", true},
	}
	for _, c := range cases {
		a, b := mustParseURL(t, c.a), mustParseURL(t, c.b)
		if got := sameOrigin(a, b); got != c.want {
			t.Errorf("sameOrigin(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u
}
