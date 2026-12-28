package agnt5

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func callingRunGateway(t *testing.T) (*Client, func() [][2]string) {
	t.Helper()
	var seen [][2]string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, [2]string{r.Header.Get("X-Parent-Run-ID"), r.Header.Get("X-Root-Run-ID")})
		if strings.HasSuffix(r.URL.Path, "/stream") {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("event: run.completed\ndata: {}\n\n"))
			return
		}
		_, _ = w.Write([]byte(`{"run_id":"run-2","batch_id":"batch-1","status":"completed","output":{}}`))
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	return client, func() [][2]string {
		got := seen
		seen = nil
		return got
	}
}

func startRuns(t *testing.T, ctx context.Context, client *Client) {
	t.Helper()
	calls := map[string]func() error{
		"run":    func() error { _, err := client.Run(ctx, "report", nil); return err },
		"submit": func() error { _, err := client.Submit(ctx, "report", nil); return err },
		"stream": func() error {
			return client.StreamEvents(ctx, "report", nil, func(ReceivedEvent) error { return nil })
		},
		"batch": func() error { _, err := client.Batch(ctx, "report", []any{map[string]any{}}); return err },
		"chat":  func() error { _, err := client.Chat(ctx, "support", ChatMessage{}); return err },
	}
	for name, call := range calls {
		if err := call(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestARunStartedFromInsideARunNamesIt(t *testing.T) {
	client, seen := callingRunGateway(t)
	inRun := func(metadata map[string]string) *Context {
		return newContext(context.Background(), Invocation{ID: "run-1", RunID: "run-1", Metadata: metadata}, nil, "")
	}
	type key struct{}
	for name, test := range map[string]struct {
		ctx  context.Context
		want [2]string
	}{
		"a handler's context": {inRun(map[string]string{"root_run_id": "run-0"}), [2]string{"run-1", "run-0"}},
		"one made from it":    {context.WithValue(inRun(nil), key{}, 1), [2]string{"run-1", "run-1"}},
		"outside a run":       {context.Background(), [2]string{}},
	} {
		startRuns(t, test.ctx, client)
		got := seen()
		if len(got) != 5 {
			t.Fatalf("%s: %d calls", name, len(got))
		}
		for _, named := range got {
			if named != test.want {
				t.Errorf("%s: named %v, want %v", name, named, test.want)
			}
		}
	}
}

func TestAParentTheCallerNamesWins(t *testing.T) {
	client, seen := callingRunGateway(t)
	ctx := newContext(context.Background(), Invocation{ID: "run-1", RunID: "run-1"}, nil, "")
	if _, err := client.Run(ctx, "report", nil, WithRunHeader("X-Parent-Run-ID", "run-9")); err != nil {
		t.Fatal(err)
	}
	own := map[string]string{"parent_run_id": "run-9"}
	if _, err := client.Batch(ctx, "report", []any{map[string]any{}}, WithBatchMetadata(own)); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Batch(ctx, "report", []any{BatchItemInput{Metadata: own}}); err != nil {
		t.Fatal(err)
	}
	want := [][2]string{{"run-9", ""}, {}, {}}
	for i, named := range seen() {
		if named != want[i] {
			t.Errorf("call %d named %v, want %v", i, named, want[i])
		}
	}
}
