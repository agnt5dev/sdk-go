package agnt5

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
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

func TestABatchItemsOwnParentLeavesTheOthersTheCallingRun(t *testing.T) {
	var header http.Header
	var body struct {
		Items []struct {
			Input    any               `json:"input"`
			Metadata map[string]string `json:"metadata"`
		} `json:"items"`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header = r.Header
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		_, _ = w.Write([]byte(`{"batch_id":"batch-1"}`))
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx := newContext(context.Background(), Invocation{
		ID: "run-1", RunID: "run-1", Metadata: map[string]string{"root_run_id": "run-0"},
	}, nil, "")

	kept := map[string]any{"input": "kept", "metadata": map[string]any{"tag": "a"}}
	items := []any{
		BatchItemInput{Input: "own", Metadata: map[string]string{"parent_run_id": "run-9"}},
		kept,
		map[string]any{"plain": true},
	}
	if _, err := client.Batch(ctx, "report", items, WithBatchRawItems()); err != nil {
		t.Fatal(err)
	}
	if got := header.Get("X-Parent-Run-ID") + header.Get("X-Root-Run-ID"); got != "" {
		t.Errorf("a header named %q, which wins over the item's own parent", got)
	}
	want := []map[string]string{
		{"parent_run_id": "run-9"},
		{"parent_run_id": "run-1", "root_run_id": "run-0", "tag": "a"},
		{"parent_run_id": "run-1", "root_run_id": "run-0"},
	}
	for i, item := range body.Items {
		if !reflect.DeepEqual(item.Metadata, want[i]) {
			t.Errorf("item %d has %v, want %v", i, item.Metadata, want[i])
		}
	}
	if !reflect.DeepEqual(body.Items[2].Input, map[string]any{"plain": true}) {
		t.Errorf("a raw item's input became %v", body.Items[2].Input)
	}
	if !reflect.DeepEqual(kept["metadata"], map[string]any{"tag": "a"}) {
		t.Errorf("the caller's item was changed to %v", kept)
	}
}
