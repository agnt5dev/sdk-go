package agnt5

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
)

// File parts in model messages. The shapes follow the Vercel AI SDK's, and
// the provider mappings and rules follow sdk-core's lm::media, which Go
// can't link; testdata/lm holds sdk-core's fixtures so the two stay in step.

const (
	// MaxFileBytes is the largest file part AGNT5 sends.
	MaxFileBytes = 20 * 1024 * 1024
	// MaxRequestMediaBytes is the largest total of file parts in one model call.
	MaxRequestMediaBytes = 50 * 1024 * 1024
)

// Part is one item of message content: a TextPart or a FilePart. A pointer
// to either works too, and is read as the value it points to.
type Part interface{ isPart() }

// TextPart is text in a message's parts.
type TextPart struct {
	Text string
}

// FilePart is a file in a message's parts. Exactly one of Data and URL is
// set, and a URL starts with http:// or https://. Decode a base64 string
// with encoding/base64 before setting Data.
type FilePart struct {
	Data      []byte
	URL       string
	MediaType string
	Filename  string
}

func (TextPart) isPart() {}
func (FilePart) isPart() {}

// Parts is a message's content parts, in order. It is a named type only so
// that JSON can decode it: encoding/json can't decode into an interface, so
// Parts reads each item's "type" itself. A []Part literal assigns to it.
type Parts []Part

// UnmarshalJSON reads a list of parts in the AI SDK's form. An unknown part
// type fails rather than being skipped, so no content is dropped silently.
func (p *Parts) UnmarshalJSON(raw []byte) error {
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return err
	}
	// An empty list is no parts, as omitempty writes it, so a message
	// decoded from "parts":[] is the same as one without parts.
	if len(items) == 0 {
		*p = nil
		return nil
	}
	parts := make(Parts, 0, len(items))
	for _, item := range items {
		var head struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if err := json.Unmarshal(item, &head); err != nil {
			return err
		}
		switch head.Type {
		case "text":
			parts = append(parts, TextPart{Text: head.Text})
		case "file":
			var file FilePart
			if err := json.Unmarshal(item, &file); err != nil {
				return err
			}
			parts = append(parts, file)
		default:
			return invalidData(head.Type, fmt.Sprintf("unknown part type %q", head.Type))
		}
	}
	*p = parts
	return nil
}

// MarshalJSON writes the AI SDK's form, {"type":"text","text":...}.
func (p TextPart) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]any{"type": "text", "text": p.Text})
}

// MarshalJSON writes the AI SDK's form, with data as base64 or the URL. A
// part with both Data and URL, or a URL that isn't http(s), fails instead
// of being written: the AI SDK's form has one data field, so writing either
// value alone would silently change the part, and a decoded copy would then
// pass checks the original fails.
func (p FilePart) MarshalJSON() ([]byte, error) {
	if err := p.checkSource(); err != nil {
		return nil, err
	}
	value := map[string]any{"type": "file", "mediaType": p.MediaType}
	if p.URL != "" {
		value["data"] = p.URL
	} else {
		value["data"] = base64.StdEncoding.EncodeToString(p.Data)
	}
	if p.Filename != "" {
		value["filename"] = p.Filename
	}
	return json.Marshal(value)
}

// UnmarshalJSON reads the AI SDK's form. String data is an http(s) URL, a
// base64 data URL or plain base64, as sdk-core's FilePart::from_string
// reads it.
func (p *FilePart) UnmarshalJSON(raw []byte) error {
	var wire struct {
		Data      string `json:"data"`
		MediaType string `json:"mediaType"`
		Filename  string `json:"filename"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return err
	}
	part, err := filePartFromString(wire.Data, wire.MediaType)
	if err != nil {
		return err
	}
	part.Filename = wire.Filename
	*p = part
	return nil
}

// checkSource refuses a part with both Data and URL, or with a URL that
// isn't http(s). A data: URL belongs in Data, decoded.
func (p FilePart) checkSource() error {
	if p.URL == "" {
		return nil
	}
	if len(p.Data) > 0 {
		return invalidData(p.MediaType, "a file part sets both Data and URL; set one")
	}
	if !isHTTPURL(p.URL) {
		return invalidData(p.URL, "a file part's URL must start with http:// or https://; decode other data into Data")
	}
	return nil
}

func isHTTPURL(value string) bool {
	lower := strings.ToLower(strings.TrimSpace(value))
	return strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://")
}

// partValue reads a part as a TextPart or FilePart value, following a
// pointer. It reports false for a nil part or any other type, which callers
// refuse: a part no mapping knows would otherwise be dropped silently.
func partValue(part Part) (Part, bool) {
	switch p := part.(type) {
	case TextPart, FilePart:
		return p, true
	case *TextPart:
		if p != nil {
			return *p, true
		}
	case *FilePart:
		if p != nil {
			return *p, true
		}
	}
	return nil, false
}

// Text is the message's text: Content, or its text parts joined by
// newlines when it has parts. Read this rather than Content, which is
// empty for a message built from parts.
func (m Message) Text() string {
	if len(m.Parts) == 0 {
		return m.Content
	}
	texts := make([]string, 0, len(m.Parts))
	for _, part := range m.Parts {
		if value, ok := partValue(part); ok {
			if text, ok := value.(TextPart); ok {
				texts = append(texts, text.Text)
			}
		}
	}
	return strings.Join(texts, "\n")
}

func filePartFromString(data, mediaType string) (FilePart, error) {
	trimmed := strings.TrimSpace(data)
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") {
		return FilePart{URL: trimmed, MediaType: mediaType}, nil
	}
	if strings.HasPrefix(lower, "data:") {
		header, payload, ok := strings.Cut(trimmed[len("data:"):], ",")
		if !ok {
			return FilePart{}, invalidData(trimmed, "a data URL has no comma before its data")
		}
		fromURL, isBase64 := strings.CutSuffix(header, ";base64")
		if !isBase64 {
			return FilePart{}, invalidData(trimmed, "only base64 data URLs are supported")
		}
		bytes, err := decodeBase64(payload)
		if err != nil {
			return FilePart{}, err
		}
		switch {
		case fromURL != "" && strings.TrimSpace(mediaType) == "":
			mediaType = fromURL
		case fromURL != "" && normalizeMediaType(fromURL) != normalizeMediaType(mediaType):
			// Refused rather than guessed at: one of the two is wrong.
			return FilePart{}, invalidData(mediaType, fmt.Sprintf("the data URL says %q but the part says %q", fromURL, mediaType))
		}
		return FilePart{Data: bytes, MediaType: mediaType}, nil
	}
	bytes, err := decodeBase64(trimmed)
	if err != nil {
		return FilePart{}, err
	}
	return FilePart{Data: bytes, MediaType: mediaType}, nil
}

func decodeBase64(value string) ([]byte, error) {
	compact := strings.Map(func(r rune) rune {
		switch r {
		case ' ', '\t', '\n', '\r':
			return -1
		}
		return r
	}, value)
	if bytes, err := base64.StdEncoding.DecodeString(compact); err == nil {
		return bytes, nil
	}
	if bytes, err := base64.URLEncoding.DecodeString(compact); err == nil {
		return bytes, nil
	}
	return nil, invalidData("", "file data is not valid base64")
}

func invalidData(content, message string) *InvalidDataContentError {
	return &InvalidDataContentError{Code: CodeInvalidDataContent, Content: content, Message: message}
}

// normalizeMediaType lower-cases a media type, drops parameters such as
// "; charset=utf-8", and maps aliases some tools write to the names
// providers accept: Anthropic, for one, refuses image/jpg.
func normalizeMediaType(mediaType string) string {
	bare, _, _ := strings.Cut(mediaType, ";")
	bare = strings.ToLower(strings.TrimSpace(bare))
	switch bare {
	case "image/jpg", "image/pjpeg":
		return "image/jpeg"
	case "audio/mp3", "audio/mpeg3", "audio/x-mp3":
		return "audio/mpeg"
	case "audio/x-wav", "audio/wave", "audio/vnd.wave":
		return "audio/wav"
	}
	return bare
}

type mediaKind int

const (
	mediaImage mediaKind = iota
	mediaPDF
	mediaAudio
	mediaOther
)

func mediaKindOf(mediaType string) mediaKind {
	normalized := normalizeMediaType(mediaType)
	switch {
	case normalized == "application/pdf":
		return mediaPDF
	case strings.HasPrefix(normalized, "image/"):
		return mediaImage
	case strings.HasPrefix(normalized, "audio/"):
		return mediaAudio
	}
	return mediaOther
}

// dataURL is the part's bytes as a data: URL, or its URL.
func (p FilePart) dataURL() string {
	if p.URL != "" {
		return p.URL
	}
	return "data:" + normalizeMediaType(p.MediaType) + ";base64," + base64.StdEncoding.EncodeToString(p.Data)
}

// defaultFilename is the filename OpenAI requires on a file part when the
// caller gave none.
func (p FilePart) defaultFilename() string {
	if p.Filename != "" {
		return p.Filename
	}
	if mediaKindOf(p.MediaType) == mediaPDF {
		return "file.pdf"
	}
	return "file"
}

// mediaProvider is the request format a provider speaks, for media. Every
// provider outside these takes no file parts in this release.
type mediaProvider string

const (
	mediaOpenAIResponses mediaProvider = "openai_responses"
	mediaOpenAIChat      mediaProvider = "openai_chat"
	mediaAnthropic       mediaProvider = "anthropic"
	mediaGoogle          mediaProvider = "google"
	mediaUnsupported     mediaProvider = "unsupported"
)

// prepareMedia checks a request's parts, then returns the messages as the
// provider mappings expect them. Every part becomes a TextPart or FilePart
// value, and a message whose parts hold no file has its text parts folded
// into Content, because tool results and tool-call turns are sent from
// Content alone. After this only user messages with files keep parts, and,
// on Anthropic, folded text as one text part. A
// request without parts is returned as it was, uncopied, so text-only
// calls behave exactly as before. providerID names the provider in errors.
func prepareMedia(messages []Message, model string, provider mediaProvider, providerID string) ([]Message, error) {
	if err := validateMedia(messages, model, provider, providerID); err != nil {
		return nil, err
	}
	if !hasParts(messages) {
		return messages, nil
	}
	out := make([]Message, len(messages))
	for i, message := range messages {
		if len(message.Parts) > 0 {
			parts := make(Parts, 0, len(message.Parts))
			textOnly := true
			for _, part := range message.Parts {
				value, _ := partValue(part)
				if _, ok := value.(FilePart); ok {
					textOnly = false
				}
				parts = append(parts, value)
			}
			message.Parts = parts
			if textOnly {
				text := message.Text()
				if provider == mediaAnthropic {
					// Anthropic reads text parts everywhere, tool results and
					// tool-call turns included. Joining them into one block
					// sends exactly what sdk-core sends.
					message.Parts = Parts{TextPart{Text: text}}
				} else {
					message.Content = text
					message.Parts = nil
				}
			}
		}
		out[i] = message
	}
	return out, nil
}

func hasParts(messages []Message) bool {
	for _, message := range messages {
		if len(message.Parts) > 0 {
			return true
		}
	}
	return false
}

// validateMedia checks a request's parts before any provider call. A
// request without parts passes untouched. providerID names the provider in
// errors.
func validateMedia(messages []Message, model string, provider mediaProvider, providerID string) error {
	if !hasParts(messages) {
		return nil
	}
	unsupported := func(functionality, model string) error {
		return &UnsupportedFunctionalityError{
			Code:          CodeUnsupportedFunctionality,
			Functionality: functionality,
			Provider:      providerID,
			Model:         model,
		}
	}

	total := 0
	for _, message := range messages {
		if len(message.Parts) == 0 {
			continue
		}
		if message.Content != "" {
			return ErrInvalidContent
		}
		files := make([]FilePart, 0, len(message.Parts))
		for _, part := range message.Parts {
			value, ok := partValue(part)
			if !ok {
				return invalidData(fmt.Sprintf("%T", part), fmt.Sprintf("a message part is %T; use a TextPart or a FilePart", part))
			}
			if file, ok := value.(FilePart); ok {
				files = append(files, file)
			}
		}
		if len(files) == 0 {
			continue
		}
		switch {
		case message.Role == MessageRoleSystem:
			return unsupported("file parts in system messages", "")
		case message.Role == MessageRoleTool || message.ToolCallID != "":
			return unsupported("file parts in tool results", "")
		case message.Role == MessageRoleAssistant:
			return unsupported("file parts in assistant messages", "")
		}

		for _, file := range files {
			if err := checkMediaType(file.MediaType); err != nil {
				return err
			}
			if err := file.checkSource(); err != nil {
				return err
			}
			if file.URL != "" {
				return unsupported("file parts with URL data", "")
			}
			size := len(file.Data)
			if size == 0 {
				// An empty file is a mistake upstream, not something to send
				// a provider.
				return invalidData(file.MediaType, "a file part has no data")
			}
			if size > MaxFileBytes {
				return &FileTooLargeError{Code: CodeFileTooLarge, Limit: FileLimitPerFile, LimitBytes: MaxFileBytes, SizeBytes: size}
			}
			total += size
			if total > MaxRequestMediaBytes {
				return &FileTooLargeError{Code: CodeFileTooLarge, Limit: FileLimitPerCall, LimitBytes: MaxRequestMediaBytes, SizeBytes: total}
			}

			functionality := normalizeMediaType(file.MediaType) + " input"
			if provider == mediaUnsupported {
				return unsupported(functionality, "")
			}
			// Unknown lets the provider decide, so a model id or media type
			// we haven't listed yet isn't blocked on an SDK release.
			if acceptsMedia(provider, model, file.MediaType) == mediaNo {
				return unsupported(functionality, model)
			}
		}
	}
	return nil
}

// checkMediaType checks for type/subtype, both IANA tokens, with optional
// parameters after a ";".
func checkMediaType(mediaType string) error {
	validToken := func(token string) bool {
		if token == "" {
			return false
		}
		for _, r := range token {
			isAlnum := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')
			if !isAlnum && !strings.ContainsRune("!#$&-^_.+", r) {
				return false
			}
		}
		return true
	}
	if mediaType == "" {
		return invalidData("", "a file part has no media type")
	}
	bare, _, _ := strings.Cut(mediaType, ";")
	kind, subtype, ok := strings.Cut(strings.TrimSpace(bare), "/")
	if !ok || !validToken(kind) || !validToken(subtype) {
		return invalidData(mediaType, fmt.Sprintf("%q is not a media type such as image/png", mediaType))
	}
	return nil
}

// eventMessages is messages as trace events and activation records show
// them: a file is its media type, size and name, never its bytes, which a
// record can't hold. Messages without parts are returned as they are, so
// their events don't change.
func eventMessages(messages []Message) any {
	// Kept thinking is encrypted: it says nothing to a reader and can push the
	// record past its size limit.
	messages, _ = messagesWithoutThinking(messages)
	if !hasParts(messages) {
		return messages
	}
	out := make([]map[string]any, 0, len(messages))
	for _, message := range messages {
		item := map[string]any{"role": message.Role, "content": message.Content}
		if message.Name != "" {
			item["name"] = message.Name
		}
		if len(message.Parts) > 0 {
			parts := make([]map[string]any, 0, len(message.Parts))
			for _, part := range message.Parts {
				value, _ := partValue(part)
				switch p := value.(type) {
				case TextPart:
					parts = append(parts, map[string]any{"type": "text", "text": p.Text})
				case FilePart:
					file := map[string]any{"type": "file", "mediaType": normalizeMediaType(p.MediaType)}
					if p.URL != "" {
						file["url"] = p.URL
					} else {
						file["size_bytes"] = len(p.Data)
					}
					if p.Filename != "" {
						file["filename"] = p.Filename
					}
					parts = append(parts, file)
				default:
					parts = append(parts, map[string]any{"type": fmt.Sprintf("%T", part)})
				}
			}
			item["parts"] = parts
		}
		if message.ToolCallID != "" {
			item["tool_call_id"] = message.ToolCallID
		}
		if len(message.ToolCalls) > 0 {
			item["tool_calls"] = message.ToolCalls
		}
		out = append(out, item)
	}
	return out
}

var (
	textPartType = reflect.TypeOf(TextPart{})
	filePartType = reflect.TypeOf(FilePart{})
	partsType    = reflect.TypeOf(Parts(nil))
)

// canonicalPart is the form a part takes in a durable digest, the same in
// every SDK: a text part is {"type":"text","text"}; a file is its media
// type, the SHA-256 and size of its bytes, and its filename when set, or
// its URL when the provider fetches it. A digest never holds the bytes,
// so it stays small and the same bytes always key the same way.
func canonicalPart(value reflect.Value) (map[string]any, bool) {
	switch value.Type() {
	case textPartType:
		return map[string]any{"type": "text", "text": value.Interface().(TextPart).Text}, true
	case filePartType:
		file := value.Interface().(FilePart)
		form := map[string]any{"type": "file", "mediaType": normalizeMediaType(file.MediaType)}
		if file.URL != "" {
			form["url"] = file.URL
		} else {
			sum := sha256.Sum256(file.Data)
			form["sha256"] = hex.EncodeToString(sum[:])
			form["size"] = len(file.Data)
		}
		if file.Filename != "" {
			form["filename"] = file.Filename
		}
		return form, true
	}
	return nil, false
}
