package agnt5

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

// The fixtures in testdata/lm are copied from sdk-core's test-fixtures/lm,
// so Go's hand-ported mappings and rules are held to the core's.

type mediaFixtureCase struct {
	Name        string          `json:"name"`
	Provider    string          `json:"provider"`
	Model       string          `json:"model"`
	Message     json.RawMessage `json:"message"`
	Expect      json.RawMessage `json:"expect"`
	ExpectError string          `json:"expect_error"`
}

func loadMediaRequestCases(t *testing.T) []mediaFixtureCase {
	t.Helper()
	raw, err := os.ReadFile("testdata/lm/media_requests.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Cases []mediaFixtureCase `json:"cases"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	return doc.Cases
}

// providerMessage maps one message the way each provider's Generate does,
// once prepareMedia has prepared it.
func providerMessage(provider string, message Message) any {
	switch provider {
	case "openai_chat":
		return openAIMessages([]Message{message})[0]
	case "anthropic":
		return anthropicMessages([]Message{message})[0]
	case "google":
		return googleContents([]Message{message})[0]
	}
	return nil
}

// asJSONValue round-trips a value through JSON so maps built in Go compare
// equal to the fixture's decoded JSON.
func asJSONValue(t *testing.T, value any) any {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestFilePartsMatchTheSharedFixture(t *testing.T) {
	ran := 0
	for _, tc := range loadMediaRequestCases(t) {
		if tc.ExpectError != "" || tc.Provider == "openai_responses" {
			// Go speaks Chat Completions only, until built-in tools bring
			// the Responses API.
			continue
		}
		t.Run(tc.Name, func(t *testing.T) {
			var message Message
			if err := json.Unmarshal(tc.Message, &message); err != nil {
				t.Fatal(err)
			}
			prepared, err := prepareMedia([]Message{message}, tc.Model, mediaProvider(tc.Provider), "provider")
			if err != nil {
				t.Fatalf("prepare: %v", err)
			}
			got := asJSONValue(t, providerMessage(tc.Provider, prepared[0]))
			var want any
			if err := json.Unmarshal(tc.Expect, &want); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				gotJSON, _ := json.Marshal(got)
				t.Fatalf("got  %s\nwant %s", gotJSON, tc.Expect)
			}
		})
		ran++
	}
	if ran == 0 {
		t.Fatal("no fixture cases ran")
	}
}

func TestFixtureErrorCasesReturnTheirErrors(t *testing.T) {
	for _, tc := range loadMediaRequestCases(t) {
		if tc.ExpectError == "" {
			continue
		}
		t.Run(tc.Name, func(t *testing.T) {
			var message Message
			// Data that doesn't decode fails here, as it would where a
			// caller's JSON is read.
			err := json.Unmarshal(tc.Message, &message)
			if err == nil {
				_, err = prepareMedia([]Message{message}, tc.Model, mediaProvider(tc.Provider), "provider")
			}
			if got := mediaErrorCode(err); got != tc.ExpectError {
				t.Fatalf("error = %v (%s), want %s", err, got, tc.ExpectError)
			}
		})
	}
}

func mediaErrorCode(err error) string {
	var invalid *InvalidDataContentError
	var unsupported *UnsupportedFunctionalityError
	var tooLarge *FileTooLargeError
	switch {
	case errors.As(err, &invalid):
		return invalid.Code
	case errors.As(err, &unsupported):
		return unsupported.Code
	case errors.As(err, &tooLarge):
		return tooLarge.Code
	case err == nil:
		return "none"
	}
	return "other: " + err.Error()
}

func TestMediaSupportMatchesTheSharedFixture(t *testing.T) {
	raw, err := os.ReadFile("testdata/lm/media_caps.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Rows []struct {
			Provider  string `json:"provider"`
			Model     string `json:"model"`
			MediaType string `json:"mediaType"`
			Support   string `json:"support"`
		} `json:"rows"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	names := map[mediaSupport]string{mediaYes: "yes", mediaNo: "no", mediaUnknown: "unknown"}
	for _, row := range doc.Rows {
		got := names[acceptsMedia(mediaProvider(row.Provider), row.Model, row.MediaType)]
		if got != row.Support {
			t.Errorf("%s %s %s = %s, want %s", row.Provider, row.Model, row.MediaType, got, row.Support)
		}
	}
}

func TestMessageWithPartsRoundTripsThroughJSON(t *testing.T) {
	message := Message{Role: MessageRoleUser, Parts: []Part{
		TextPart{Text: "What is in this image?"},
		FilePart{Data: []byte{0x89, 'P', 'N', 'G'}, MediaType: "image/png", Filename: "cat.png"},
		FilePart{URL: "https://example.com/a.pdf", MediaType: "application/pdf"},
	}}
	raw, err := json.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `{"data":"iVBORw==","filename":"cat.png","mediaType":"image/png","type":"file"}`) {
		t.Fatalf("file part not in the AI SDK's form: %s", raw)
	}
	var decoded Message
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, message) {
		t.Fatalf("decoded %#v\nwant    %#v", decoded, message)
	}
	if decoded.Text() != "What is in this image?" {
		t.Fatalf("Text() = %q", decoded.Text())
	}
}

func TestTextOnlyMessageJSONIsUnchanged(t *testing.T) {
	raw, err := json.Marshal(Message{Role: MessageRoleUser, Content: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != `{"role":"user","content":"hello"}` {
		t.Fatalf("json = %s", raw)
	}
}

func TestDataURLMediaTypeFillsOrMustMatchThePart(t *testing.T) {
	part, err := filePartFromString("data:image/png;base64,aGk=", "")
	if err != nil || part.MediaType != "image/png" || string(part.Data) != "hi" {
		t.Fatalf("part = %#v, err = %v", part, err)
	}
	if _, err := filePartFromString("DATA:image/jpg;base64,aGk=", "IMAGE/JPEG"); err != nil {
		t.Fatalf("aliases should match: %v", err)
	}
	_, err = filePartFromString("data:image/png;base64,aGk=", "image/jpeg")
	var invalid *InvalidDataContentError
	if !errors.As(err, &invalid) {
		t.Fatalf("err = %v", err)
	}
	if part, _ := filePartFromString("HTTPS://example.com/a.png", "image/png"); part.URL == "" {
		t.Fatal("upper-case scheme should read as a URL")
	}
}

func TestMediaTypesAreNormalizedForProviders(t *testing.T) {
	for given, want := range map[string]string{
		"image/jpg":                 "image/jpeg",
		"IMAGE/PNG":                 "image/png",
		"text/plain; charset=utf-8": "text/plain",
		"audio/mp3":                 "audio/mpeg",
		"audio/x-wav":               "audio/wav",
	} {
		if got := normalizeMediaType(given); got != want {
			t.Errorf("%s = %s, want %s", given, got, want)
		}
	}
}

func TestValidateMediaRules(t *testing.T) {
	png := FilePart{Data: []byte{1, 2, 3}, MediaType: "image/png"}
	user := func(parts ...Part) []Message { return []Message{{Role: MessageRoleUser, Parts: parts}} }

	if err := validateMedia([]Message{{Role: MessageRoleUser, Content: "hi"}}, "mistral-large", mediaUnsupported, "mistral"); err != nil {
		t.Fatalf("text-only request: %v", err)
	}
	if err := validateMedia([]Message{{Role: MessageRoleUser, Content: "hi", Parts: []Part{png}}}, "gpt-4o", mediaOpenAIChat, "OpenAI"); !errors.Is(err, ErrInvalidContent) {
		t.Fatalf("content and parts: %v", err)
	}
	for _, file := range []FilePart{
		{MediaType: "image/png"},
		{Data: []byte{1}, URL: "https://example.com/a.png", MediaType: "image/png"},
		{Data: []byte{1}, MediaType: "png"},
	} {
		if got := mediaErrorCode(validateMedia(user(file), "gpt-4o", mediaOpenAIChat, "OpenAI")); got != "invalid_data_content" {
			t.Errorf("%#v: %s", file, got)
		}
	}
	err := validateMedia(user(FilePart{URL: "https://example.com/a.png", MediaType: "image/png"}), "gpt-4o", mediaOpenAIChat, "OpenAI")
	var unsupported *UnsupportedFunctionalityError
	if !errors.As(err, &unsupported) || unsupported.Functionality != "file parts with URL data" {
		t.Fatalf("URL data: %v", err)
	}
	err = validateMedia([]Message{{Role: MessageRoleSystem, Parts: []Part{png}}}, "gpt-4o", mediaOpenAIChat, "OpenAI")
	if !errors.As(err, &unsupported) || unsupported.Functionality != "file parts in system messages" {
		t.Fatalf("system message: %v", err)
	}
	err = validateMedia(user(png), "mistral-large", mediaUnsupported, "mistral")
	if !errors.As(err, &unsupported) || unsupported.Provider != "mistral" || unsupported.Model != "" {
		t.Fatalf("unsupported provider: %v", err)
	}
	err = validateMedia(user(FilePart{Data: []byte{1}, MediaType: "audio/wav"}), "claude-sonnet-4-6", mediaAnthropic, "Anthropic")
	if !errors.As(err, &unsupported) || unsupported.Model != "claude-sonnet-4-6" || unsupported.Retryable() {
		t.Fatalf("model refusal: %v", err)
	}
	if err := validateMedia(user(png), "claude-future-9", mediaAnthropic, "Anthropic"); err != nil {
		t.Fatalf("unknown model should go to the provider: %v", err)
	}

	big := FilePart{Data: make([]byte, MaxFileBytes+1), MediaType: "image/png"}
	var tooLarge *FileTooLargeError
	if err := validateMedia(user(big), "gpt-4o", mediaOpenAIChat, "OpenAI"); !errors.As(err, &tooLarge) || tooLarge.Limit != "per-file" {
		t.Fatalf("per-file: %v", err)
	}
	full := FilePart{Data: make([]byte, MaxFileBytes), MediaType: "image/png"}
	if err := validateMedia(user(full, full, full), "gpt-4o", mediaOpenAIChat, "OpenAI"); !errors.As(err, &tooLarge) || tooLarge.Limit != "per-call" {
		t.Fatalf("per-call: %v", err)
	}
}

func TestModelsRefuseFilesBeforeAnyRequest(t *testing.T) {
	requests := 0
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests++
		return jsonResponse(req, http.StatusOK, `{}`), nil
	})}
	request := GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Parts: []Part{
		FilePart{Data: []byte{1}, MediaType: "image/png"},
	}}}}
	models := map[string]LanguageModel{
		"mistral":  NewMistralModel(OpenAIConfig{APIKey: "k", Model: "mistral-large", HTTPClient: client}),
		"gpt-3.5":  NewOpenAIModel(OpenAIConfig{APIKey: "k", Model: "gpt-3.5-turbo", HTTPClient: client}),
		"claude-2": NewAnthropicModel(AnthropicConfig{APIKey: "k", Model: "claude-2.1", HTTPClient: client}),
	}
	for name, model := range models {
		_, err := model.Generate(context.Background(), request)
		var unsupported *UnsupportedFunctionalityError
		if !errors.As(err, &unsupported) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	if requests != 0 {
		t.Fatalf("%d provider requests were sent", requests)
	}
}

func TestOpenAIModelSendsFileParts(t *testing.T) {
	var captured map[string]any
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if err := json.NewDecoder(req.Body).Decode(&captured); err != nil {
			t.Fatal(err)
		}
		return jsonResponse(req, http.StatusOK, `{"choices":[{"message":{"content":"a cat"}}]}`), nil
	})}
	model := NewOpenAIModel(OpenAIConfig{APIKey: "k", Model: "gpt-4o", HTTPClient: client})
	resp, err := model.Generate(context.Background(), GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Parts: []Part{
		TextPart{Text: "What is this?"},
		FilePart{Data: []byte("hi"), MediaType: "image/jpg"},
	}}}})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Content != "a cat" {
		t.Fatalf("content = %q", resp.Content)
	}
	content := captured["messages"].([]any)[0].(map[string]any)["content"].([]any)
	image := content[1].(map[string]any)["image_url"].(map[string]any)["url"]
	if image != "data:image/jpeg;base64,aGk=" {
		t.Fatalf("image url = %v", image)
	}
}

func TestEventMessagesDescribeFilesWithoutBytes(t *testing.T) {
	messages := []Message{{Role: MessageRoleUser, Parts: []Part{
		TextPart{Text: "look"},
		FilePart{Data: make([]byte, 12), MediaType: "image/png", Filename: "a.png"},
	}}}
	raw, _ := json.Marshal(eventMessages(messages))
	want := `[{"content":"","parts":[{"text":"look","type":"text"},{"filename":"a.png","mediaType":"image/png","size_bytes":12,"type":"file"}],"role":"user"}]`
	if string(raw) != want {
		t.Fatalf("got  %s\nwant %s", raw, want)
	}
}

func TestTextPartsInToolResultsReachEveryProvider(t *testing.T) {
	result := Message{Role: MessageRoleTool, ToolCallID: "call-1", Name: "lookup", Parts: []Part{TextPart{Text: `{"ok":true}`}}}
	if err := validateMedia([]Message{result}, "claude-sonnet-4-6", mediaAnthropic, "Anthropic"); err != nil {
		t.Fatal(err)
	}
	anthropic := anthropicMessages([]Message{result})[0]["content"].([]map[string]any)[0]["content"]
	if anthropic != `{"ok":true}` {
		t.Fatalf("anthropic tool_result content = %v", anthropic)
	}
	google := googleContents([]Message{result})[0]["parts"].([]map[string]any)[0]["functionResponse"].(map[string]any)["response"]
	if !reflect.DeepEqual(google, map[string]any{"ok": true}) {
		t.Fatalf("google functionResponse = %v", google)
	}
}

func TestOpenAIAliasIsCheckedAsItsUnderlyingModel(t *testing.T) {
	requests := 0
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests++
		return jsonResponse(req, http.StatusOK, `{}`), nil
	})}
	model := NewOpenAIModel(OpenAIConfig{APIKey: "k", Model: "house-model", UnderlyingModel: "gpt-3.5-turbo", HTTPClient: client})
	_, err := model.Generate(context.Background(), GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Parts: []Part{
		FilePart{Data: []byte{1}, MediaType: "image/png"},
	}}}})
	var unsupported *UnsupportedFunctionalityError
	if !errors.As(err, &unsupported) || unsupported.Model != "gpt-3.5-turbo" || requests != 0 {
		t.Fatalf("err = %v, requests = %d", err, requests)
	}
}

func TestOnlyOpenAIsOwnHostTakesFiles(t *testing.T) {
	for baseURL, want := range map[string]mediaProvider{
		"https://api.openai.com":                   mediaOpenAIChat,
		"https://API.OpenAI.com/":                  mediaOpenAIChat,
		"https://api.openai.com.example.net":       mediaUnsupported,
		"https://proxy.example.net/api.openai.com": mediaUnsupported,
		"https://my.openai.azure.com":              mediaUnsupported,
	} {
		if got := openAIMediaProvider(baseURL); got != want {
			t.Errorf("%s = %s, want %s", baseURL, got, want)
		}
	}
	for baseURL, want := range map[string]string{
		"https://api.openai.com":             "openai",
		"https://x.openai.azure.com":         "azure-openai",
		"https://api.groq.com/openai":        "groq",
		"http://localhost:11434":             "ollama",
		"https://api.openai.com.example.net": "openai-compatible",
		"https://llm.internal.example":       "openai-compatible",
	} {
		if got := openAIProviderID(baseURL); got != want {
			t.Errorf("%s id = %q, want %q", baseURL, got, want)
		}
	}
}

func TestDurableModelKeyCoversFileParts(t *testing.T) {
	digest := func(data []byte) []byte {
		request := GenerateRequest{Model: "gpt-4o", Messages: []Message{{Role: MessageRoleUser, Parts: []Part{
			TextPart{Text: "What is this?"},
			FilePart{Data: data, MediaType: "image/png"},
		}}}}
		value, err := canonicalActivationValue(modelActivationInput{Provider: "openai", Request: request})
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	if reflect.DeepEqual(digest([]byte{1}), digest([]byte{2})) {
		t.Fatal("two different images give the same durable model key, so a replay could return the other image's answer")
	}
	if !reflect.DeepEqual(digest([]byte{1}), digest([]byte{1})) {
		t.Fatal("the same request gives different keys")
	}
}

// bodyRecordingClient records each request body and answers with an empty
// OpenAI-style reply, which every provider's parser accepts.
func bodyRecordingClient(bodies *[]map[string]any) *http.Client {
	return &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		var body map[string]any
		_ = json.NewDecoder(req.Body).Decode(&body)
		*bodies = append(*bodies, body)
		return jsonResponse(req, http.StatusOK, `{"choices":[{"message":{"content":"ok"}}]}`), nil
	})}
}

func TestPointerPartsAreSentLikeValues(t *testing.T) {
	var bodies []map[string]any
	client := bodyRecordingClient(&bodies)
	message := Message{Role: MessageRoleUser, Parts: []Part{
		&TextPart{Text: "describe"},
		&FilePart{Data: []byte("hi"), MediaType: "image/png"},
	}}
	if message.Text() != "describe" {
		t.Fatalf("Text() = %q", message.Text())
	}
	model := NewOpenAIModel(OpenAIConfig{APIKey: "k", Model: "gpt-4o", HTTPClient: client})
	if _, err := model.Generate(context.Background(), GenerateRequest{Messages: []Message{message}}); err != nil {
		t.Fatal(err)
	}
	content := bodies[0]["messages"].([]any)[0].(map[string]any)["content"].([]any)
	if len(content) != 2 || content[1].(map[string]any)["type"] != "image_url" {
		t.Fatalf("content = %v", content)
	}

	// A provider that takes no files refuses a pointer file too.
	bodies = nil
	mistral := NewMistralModel(OpenAIConfig{APIKey: "k", Model: "mistral-large", HTTPClient: client})
	_, err := mistral.Generate(context.Background(), GenerateRequest{Messages: []Message{message}})
	var unsupported *UnsupportedFunctionalityError
	if !errors.As(err, &unsupported) || len(bodies) != 0 {
		t.Fatalf("err = %v, requests = %d", err, len(bodies))
	}
}

func TestUnknownOrNilPartsAreRefused(t *testing.T) {
	for name, part := range map[string]Part{
		"nil":              nil,
		"nil file pointer": (*FilePart)(nil),
		"nil text pointer": (*TextPart)(nil),
	} {
		messages := []Message{{Role: MessageRoleUser, Parts: []Part{TextPart{Text: "hi"}, part}}}
		if got := mediaErrorCode(validateMedia(messages, "gpt-4o", mediaOpenAIChat, "openai")); got != CodeInvalidDataContent {
			t.Errorf("%s: %s", name, got)
		}
	}
}

func TestMessageEmbeddedInAStructDecodesItsNeighbors(t *testing.T) {
	var in struct {
		Message
		Extra string `json:"extra"`
	}
	raw := `{"role":"user","parts":[{"type":"text","text":"hi"}],"extra":"keep me"}`
	if err := json.Unmarshal([]byte(raw), &in); err != nil {
		t.Fatal(err)
	}
	if in.Extra != "keep me" || in.Text() != "hi" {
		t.Fatalf("decoded %#v", in)
	}
	// Decoding into a message keeps fields the JSON doesn't set, as
	// encoding/json does for any struct.
	message := Message{Name: "ana"}
	if err := json.Unmarshal([]byte(`{"role":"user","content":"hi"}`), &message); err != nil {
		t.Fatal(err)
	}
	if message.Name != "ana" {
		t.Fatalf("name = %q", message.Name)
	}
}

func TestEmptyPartsListIsNoParts(t *testing.T) {
	var message Message
	if err := json.Unmarshal([]byte(`{"role":"user","content":"hi","parts":[]}`), &message); err != nil {
		t.Fatal(err)
	}
	if message.Parts != nil {
		t.Fatalf("parts = %#v", message.Parts)
	}
	if err := validateMedia([]Message{message}, "gpt-4o", mediaOpenAIChat, "openai"); err != nil {
		t.Fatalf("a text message decoded with an empty list should pass: %v", err)
	}
}

func TestFilePartSourcesAreOneAndHTTP(t *testing.T) {
	dataURL := FilePart{URL: "data:image/png;base64,aGk=", MediaType: "image/png"}
	both := FilePart{Data: []byte("hi"), URL: "https://example.com/a.png", MediaType: "image/png"}
	for name, file := range map[string]FilePart{"data URL in URL": dataURL, "both": both} {
		messages := []Message{{Role: MessageRoleUser, Parts: []Part{file}}}
		if got := mediaErrorCode(validateMedia(messages, "gpt-4o", mediaOpenAIChat, "openai")); got != CodeInvalidDataContent {
			t.Errorf("%s: validate = %s", name, got)
		}
		// Marshalling fails too, rather than writing one of the two and
		// handing back a part that passes the checks the original failed.
		_, err := json.Marshal(Message{Role: MessageRoleUser, Parts: []Part{file}})
		var invalid *InvalidDataContentError
		if !errors.As(err, &invalid) {
			t.Errorf("%s: marshal err = %v", name, err)
		}
	}
}

func TestEveryProviderRefusesFilesBeforeAnyRequest(t *testing.T) {
	var bodies []map[string]any
	client := bodyRecordingClient(&bodies)
	png := FilePart{Data: []byte{1}, MediaType: "image/png"}
	user := []Message{{Role: MessageRoleUser, Parts: []Part{png}}}
	// Gemini takes images, so its case is a file in a system message.
	system := []Message{{Role: MessageRoleSystem, Parts: []Part{png}}}
	for _, tc := range []struct {
		name     string
		model    LanguageModel
		messages []Message
		provider string
	}{
		{"openai", NewOpenAIModel(OpenAIConfig{APIKey: "k", Model: "gpt-3.5-turbo", HTTPClient: client}), user, "openai"},
		{"anthropic", NewAnthropicModel(AnthropicConfig{APIKey: "k", Model: "claude-2.1", HTTPClient: client}), user, "anthropic"},
		{"google", NewGoogleModel(GoogleConfig{APIKey: "k", Model: "gemini-2.5-flash", HTTPClient: client}), system, "google"},
		{"mistral", NewMistralModel(OpenAIConfig{APIKey: "k", Model: "mistral-large", HTTPClient: client}), user, "mistral"},
		{"groq", NewGroqModel(OpenAIConfig{APIKey: "k", Model: "llama-3.3-70b", HTTPClient: client}), user, "groq"},
		{"azure", NewAzureOpenAIModel(AzureOpenAIConfig{Endpoint: "https://x.openai.azure.com", APIKey: "k", Deployment: "d", HTTPClient: client}), user, "azure-openai"},
		{"compatible", NewOpenAIModel(OpenAIConfig{BaseURL: "https://llm.internal.example", APIKey: "k", Model: "m", HTTPClient: client}), user, "openai-compatible"},
	} {
		_, err := tc.model.Generate(context.Background(), GenerateRequest{Messages: tc.messages})
		var unsupported *UnsupportedFunctionalityError
		if !errors.As(err, &unsupported) || unsupported.Provider != tc.provider {
			t.Errorf("%s: err = %v", tc.name, err)
		}
	}
	if len(bodies) != 0 {
		t.Fatalf("%d provider requests were sent", len(bodies))
	}
}

func TestSystemMessageFromTextPartsReachesEveryProvider(t *testing.T) {
	var bodies []map[string]any
	client := bodyRecordingClient(&bodies)
	messages := []Message{
		{Role: MessageRoleSystem, Parts: []Part{TextPart{Text: "Be brief."}, TextPart{Text: "Use French."}}},
		{Role: MessageRoleUser, Content: "hi"},
	}
	models := []LanguageModel{
		NewOpenAIModel(OpenAIConfig{APIKey: "k", Model: "gpt-4o", HTTPClient: client}),
		NewAnthropicModel(AnthropicConfig{APIKey: "k", Model: "claude-sonnet-4-6", HTTPClient: client}),
		NewGoogleModel(GoogleConfig{APIKey: "k", Model: "gemini-2.5-flash", HTTPClient: client}),
	}
	for _, model := range models {
		_, _ = model.Generate(context.Background(), GenerateRequest{Messages: messages})
	}
	if len(bodies) != 3 {
		t.Fatalf("requests = %d", len(bodies))
	}
	want := "Be brief.\nUse French."
	if got := bodies[0]["messages"].([]any)[0].(map[string]any)["content"]; got != want {
		t.Errorf("openai system = %v", got)
	}
	if got := bodies[1]["system"]; got != want {
		t.Errorf("anthropic system = %v", got)
	}
	instruction := bodies[2]["systemInstruction"].(map[string]any)["parts"].([]any)[0].(map[string]any)["text"]
	if instruction != want {
		t.Errorf("google systemInstruction = %v", instruction)
	}
}

func TestTextPartsInToolTurnsAreSentToOpenAIAsText(t *testing.T) {
	var bodies []map[string]any
	model := NewOpenAIModel(OpenAIConfig{APIKey: "k", Model: "gpt-4o", HTTPClient: bodyRecordingClient(&bodies)})
	_, err := model.Generate(context.Background(), GenerateRequest{Messages: []Message{
		{Role: MessageRoleUser, Content: "Weather?"},
		{Role: MessageRoleAssistant, Parts: []Part{TextPart{Text: "Let me check."}}, ToolCalls: []ToolCall{{ID: "call-1", Name: "weather"}}},
		{Role: MessageRoleTool, ToolCallID: "call-1", Parts: []Part{TextPart{Text: "sunny"}, TextPart{Text: "20C"}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	sent := bodies[0]["messages"].([]any)
	if got := sent[1].(map[string]any)["content"]; got != "Let me check." {
		t.Errorf("assistant content = %v", got)
	}
	if got := sent[2].(map[string]any)["content"]; got != "sunny\n20C" {
		t.Errorf("tool content = %v", got)
	}
}

func TestLMStartedEventHoldsNoFileBytes(t *testing.T) {
	ctx := newContext(context.Background(), Invocation{ID: "run-1", RunID: "run-1", ComponentName: "workflow", ComponentType: ComponentTypeWorkflow}, nil, "")
	file := []byte("a file whose bytes must stay out of traces")
	_, err := ctx.Generate(StaticModel{Model: "gpt-4o", Content: "ok"}, GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Parts: []Part{
		TextPart{Text: "look"},
		FilePart{Data: file, MediaType: "image/png"},
	}}}})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(requireSingleEvent(t, ctx.Events(), "lm.started").Data)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), base64.StdEncoding.EncodeToString(file)) || !strings.Contains(string(raw), `"size_bytes":42`) {
		t.Fatalf("lm.started data = %s", raw)
	}
}

func TestDurableModelRefusesFilesBeforeBeginning(t *testing.T) {
	writer := &recordingActivationWriter{}
	ctx := newActivationTestContext(writer)
	var bodies []map[string]any
	model := NewOpenAIModel(OpenAIConfig{APIKey: "k", Model: "gpt-3.5-turbo", HTTPClient: bodyRecordingClient(&bodies)})
	_, err := ctx.Generate(model, GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Parts: []Part{
		FilePart{Data: []byte{1}, MediaType: "image/png"},
	}}}})
	var unsupported *UnsupportedFunctionalityError
	if !errors.As(err, &unsupported) {
		t.Fatalf("err = %v", err)
	}
	if len(writer.beginRequests) != 0 || len(bodies) != 0 {
		t.Fatalf("begins = %d, requests = %d", len(writer.beginRequests), len(bodies))
	}
}

func TestDurableModelInputDataHoldsNoFileBytes(t *testing.T) {
	writer := &recordingActivationWriter{}
	ctx := newActivationTestContext(writer)
	file := []byte("a file whose bytes must stay out of activation records")
	_, err := ctx.Generate(StaticModel{Model: "gpt-4o", Content: "ok"}, GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Parts: []Part{
		FilePart{Data: file, MediaType: "image/png", Filename: "a.png"},
	}}}})
	if err != nil {
		t.Fatal(err)
	}
	input := string(writer.beginRequests[0].GetInputData())
	if strings.Contains(input, base64.StdEncoding.EncodeToString(file)) || !strings.Contains(input, `"filename":"a.png"`) {
		t.Fatalf("input data = %s", input)
	}
}

func TestPermanentModelErrorIsNeverRetryable(t *testing.T) {
	writer := &recordingActivationWriter{}
	ctx := newActivationTestContext(writer)
	model := &activationAwareModel{err: &FileTooLargeError{Code: CodeFileTooLarge, Limit: FileLimitPerFile}}
	_, err := ctx.Generate(model, GenerateRequest{
		Model:          "openai/gpt-test",
		Messages:       []Message{{Role: MessageRoleUser, Content: "hello"}},
		RecoveryPolicy: RecoveryPolicyIdempotentRetry,
	})
	if err == nil || len(writer.failRequests) != 1 || writer.failRequests[0].GetRetryable() {
		t.Fatalf("err = %v, failures = %v", err, writer.failRequests)
	}
}

func TestStepDoesNotRetryAPermanentError(t *testing.T) {
	refused := &UnsupportedFunctionalityError{Code: CodeUnsupportedFunctionality}
	t.Run("in process", func(t *testing.T) {
		ctx := newContext(context.Background(), Invocation{ID: "run-1", RunID: "run-1", ComponentName: "workflow", ComponentType: ComponentTypeWorkflow}, nil, "")
		calls := 0
		_, err := runStep(ctx, "describe", "", nil, func(context.Context, string) (int, error) {
			calls++
			return 0, refused
		}, &StepConfig{MaxAttempts: 3, InitialInterval: time.Millisecond})
		if !errors.Is(err, refused) || calls != 1 {
			t.Fatalf("calls = %d, err = %v", calls, err)
		}
	})
	t.Run("durable", func(t *testing.T) {
		j := newDeclaredJournal()
		work, _ := NewStep("describe", func(*Context, int) (int, error) { return 0, refused }, StepConfig{MaxAttempts: 3})
		_, err := work.Execute(declaredContext(j, "run-1"), 0, "same")
		if !errors.Is(err, refused) || len(j.failures) != 1 || j.failures[0].GetRetryable() {
			t.Fatalf("failures = %v, err = %v", j.failures, err)
		}
	})
}

func TestTextOnlyModelDigestIsUnchanged(t *testing.T) {
	// Pinned before file parts existed: a request without parts must key
	// exactly as it did, so runs started on an older SDK still replay.
	temperature := 0.5
	request := GenerateRequest{
		Model: "gpt-4o",
		Messages: []Message{
			{Role: MessageRoleSystem, Content: "Be brief."},
			{Role: MessageRoleUser, Content: "What is the weather?", Name: "ana"},
			{Role: MessageRoleAssistant, ToolCalls: []ToolCall{{ID: "call-1", Name: "weather", Arguments: map[string]any{"city": "Paris"}}}},
			{Role: MessageRoleTool, ToolCallID: "call-1", Content: `{"temp":20}`},
		},
		Temperature: &temperature,
	}
	digest := func(request GenerateRequest) string {
		value, err := canonicalActivationValue(modelActivationInput{Provider: "openai", Request: request})
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(value)
		return hex.EncodeToString(sum[:])
	}
	const pinned = "9e848d2308f5ee13548f0901a112d6eb3a519250593955888728204ad4394669"
	if got := digest(request); got != pinned {
		t.Fatalf("digest = %s, want %s", got, pinned)
	}
	request.Messages[1].Parts = Parts{}
	if got := digest(request); got != pinned {
		t.Fatalf("an empty parts list changed the digest to %s", got)
	}
}

func TestFilePartDigestUsesTheSharedCanonicalForm(t *testing.T) {
	canonical := func(value any) string {
		out, err := canonicalActivationValue(value)
		if err != nil {
			t.Fatal(err)
		}
		return string(out)
	}
	data := []byte("image bytes")
	sum := sha256.Sum256(data)
	file := FilePart{Data: data, MediaType: "IMAGE/JPG", Filename: "a.jpg"}
	want := canonical(map[string]any{
		"type":      "file",
		"mediaType": "image/jpeg",
		"sha256":    hex.EncodeToString(sum[:]),
		"size":      len(data),
		"filename":  "a.jpg",
	})
	if got := canonical(file); got != want {
		t.Fatalf("file = %s\nwant   %s", got, want)
	}
	if got := canonical(&file); got != want {
		t.Fatalf("pointer file = %s", got)
	}
	if got := canonical(Parts{file}); strings.Contains(got, base64.RawURLEncoding.EncodeToString(data)) {
		t.Fatalf("digest holds the bytes: %s", got)
	}
	if got, want := canonical(TextPart{Text: "hi"}), canonical(map[string]any{"type": "text", "text": "hi"}); got != want {
		t.Fatalf("text = %s\nwant   %s", got, want)
	}
	url := FilePart{URL: "https://example.com/a.png", MediaType: "image/png"}
	if got, want := canonical(url), canonical(map[string]any{"type": "file", "mediaType": "image/png", "url": url.URL}); got != want {
		t.Fatalf("url = %s\nwant  %s", got, want)
	}
}

func TestInvalidContentIsNotRetried(t *testing.T) {
	if !permanentError(ErrInvalidContent) {
		t.Fatal("ErrInvalidContent should be permanent")
	}
	if !permanentError(fmt.Errorf("model call: %w", ErrInvalidContent)) {
		t.Fatal("a wrapped ErrInvalidContent should be permanent")
	}
	if permanentError(errors.New("provider unavailable")) {
		t.Fatal("an unclassified error must stay retryable")
	}
}

func TestTypedNilModelReturnsAnErrorInsteadOfPanicking(t *testing.T) {
	request := GenerateRequest{Messages: []Message{{Role: MessageRoleUser, Content: "hello"}}}
	for name, model := range map[string]LanguageModel{
		"openai":    (*OpenAIModel)(nil),
		"anthropic": (*AnthropicModel)(nil),
		"google":    (*GoogleModel)(nil),
	} {
		t.Run(name, func(t *testing.T) {
			ctx := newActivationTestContext(&recordingActivationWriter{})
			_, err := ctx.Generate(model, request)
			if err == nil || err.Error() != "agnt5: nil model" {
				t.Fatalf("err = %v", err)
			}
		})
	}
}
