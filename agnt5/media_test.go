package agnt5

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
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

// providerMessage maps one message the way each provider's Generate does.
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
			if err := validateMedia([]Message{message}, tc.Model, mediaProvider(tc.Provider), "provider"); err != nil {
				t.Fatalf("validate: %v", err)
			}
			got := asJSONValue(t, providerMessage(tc.Provider, message))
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
				err = validateMedia([]Message{message}, tc.Model, mediaProvider(tc.Provider), "provider")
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
	if got := openAIProviderName("https://x.openai.azure.com"); got != "Azure OpenAI" {
		t.Errorf("azure name = %q", got)
	}
	if got := openAIProviderName("https://api.groq.com/openai"); got != "this OpenAI-compatible provider" {
		t.Errorf("groq name = %q", got)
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
