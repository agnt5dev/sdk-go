package agnt5

import (
	"regexp"
	"strconv"
	"strings"
)

// Model rules mirroring sdk-core's lm::model_caps. Newer reasoning models
// reject sampling parameters (`temperature`, `top_p`) with a 400 instead of
// ignoring them (AGNT5-1403, AGNT5-1456).

var (
	bedrockVersionSuffix = regexp.MustCompile(`-v\d+:\d+$`)
	openAIGPTMajor       = regexp.MustCompile(`^gpt-(\d+)`)
	openAIOSeries        = regexp.MustCompile(`^o\d+(-|$)`)
	claudeVersionPart    = regexp.MustCompile(`^\d{1,2}$`)
)

// bareModelName strips `provider/` prefixes, Bedrock region and vendor
// prefixes (`us.anthropic.`), a Vertex `@version` suffix and a Bedrock
// `-v1:0` suffix.
func bareModelName(model string) string {
	name := strings.ToLower(strings.TrimSpace(model))
	if idx := strings.LastIndex(name, "/"); idx >= 0 {
		name = name[idx+1:]
	}
	if _, rest, ok := strings.Cut(name, "anthropic."); ok {
		name = rest
	}
	name, _, _ = strings.Cut(name, "@")
	return bedrockVersionSuffix.ReplaceAllString(name, "")
}

// isOpenAIReasoningModel reports whether an OpenAI model rejects sampling
// parameters and takes `max_completion_tokens` instead of `max_tokens`:
// gpt-5 and every later `gpt-N`, and the o-series. gpt-4o, gpt-4.1 and
// gpt-oss still accept them.
func isOpenAIReasoningModel(model string) bool {
	name := bareModelName(model)
	if match := openAIGPTMajor.FindStringSubmatch(name); match != nil {
		major, err := strconv.Atoi(match[1])
		return err == nil && major >= 5
	}
	return openAIOSeries.MatchString(name)
}

// claudeRejectsSamplingParams reports whether a Claude model rejects
// `temperature` and `top_p`: everything after Opus 4.6 / Sonnet 4.6 / Haiku
// 4.5 (the cutoff is per family), including Fable. New or unrecognised Claude models count as rejecting,
// since dropping a sampling parameter degrades quietly while sending one fails
// the call.
func claudeRejectsSamplingParams(model string) bool {
	return claudeIsNewerThan(model, func(family string) int {
		if family == "haiku" {
			return 5
		}
		return 6
	})
}

// claudeAcceptsEffort reports whether a Claude model takes
// `output_config.effort`: Opus from 4.5, Sonnet from 4.6, Haiku from 5, and
// every later family. Older ones fail the call.
func claudeAcceptsEffort(model string) bool {
	return claudeIsNewerThan(model, func(family string) int {
		if family == "opus" {
			return 4
		}
		return 5
	})
}

// claudeIsNewerThan reports whether a Claude model is newer than its family's
// cutoff, a minor version of Claude 4. A new or unrecognised Claude model
// counts as newer; any other model doesn't. Version-first ids
// (claude-3-5-haiku) are all 3.x or older.
func claudeIsNewerThan(model string, lastMinor func(family string) int) bool {
	name := bareModelName(model)
	rest, ok := strings.CutPrefix(name, "claude-")
	if !ok {
		return false
	}
	var version []int
	family := ""
	for _, token := range strings.FieldsFunc(rest, func(r rune) bool { return r == '-' || r == '.' }) {
		if claudeVersionPart.MatchString(token) {
			part, _ := strconv.Atoi(token)
			version = append(version, part)
			continue
		}
		if len(version) > 0 {
			break
		}
		switch token {
		case "opus", "sonnet", "haiku", "instant":
			family = token
		default:
			return true
		}
	}
	if len(version) == 0 {
		return true
	}
	minor := 0
	if len(version) > 1 {
		minor = version[1]
	}
	return version[0] > 4 || (version[0] == 4 && minor > lastMinor(family))
}

// claudeDefaultMaxTokens is the output budget for a Claude call that sets
// none. Thinking counts toward it, so thinking models get more room.
func claudeDefaultMaxTokens(model string) int {
	if claudeRejectsSamplingParams(model) {
		return 16384
	}
	return 4096
}

// openAIToolsNeedNoReasoning reports whether Chat Completions only accepts
// tools on this model with `reasoning_effort: "none"` (gpt-6 and later).
func openAIToolsNeedNoReasoning(model string) bool {
	match := openAIGPTMajor.FindStringSubmatch(bareModelName(model))
	if match == nil {
		return false
	}
	major, err := strconv.Atoi(match[1])
	return err == nil && major >= 6
}

// mediaSupport is whether a model accepts a file of a media type in a user
// message.
type mediaSupport int

const (
	mediaYes mediaSupport = iota
	mediaNo
	// mediaUnknown is a model or media type these rules don't know. The
	// call goes through and the provider decides, so a new model isn't
	// blocked on an SDK release.
	mediaUnknown
)

// documentedMediaTypes are the media types every provider that takes files
// documents. The rules only vouch for these; any other type on a model that
// takes files is left to the provider.
var documentedMediaTypes = map[string]bool{
	"image/png":       true,
	"image/jpeg":      true,
	"image/gif":       true,
	"image/webp":      true,
	"application/pdf": true,
	"audio/wav":       true,
	"audio/mpeg":      true,
}

// acceptsMedia mirrors sdk-core's model_caps::accepts_media, held to it by
// testdata/lm/media_caps.json.
func acceptsMedia(provider mediaProvider, model, mediaType string) mediaSupport {
	mediaType = normalizeMediaType(mediaType)
	kind := mediaKindOf(mediaType)
	name := bareModelName(model)
	var support mediaSupport
	switch provider {
	case mediaAnthropic:
		support = claudeAcceptsMedia(name, kind)
	case mediaGoogle:
		support = mediaUnknown
		if strings.HasPrefix(name, "gemini-") {
			support = mediaYes
		}
	case mediaOpenAIResponses, mediaOpenAIChat:
		support = openAIAcceptsMedia(provider, name, kind, mediaType)
	default:
		return mediaNo
	}
	if support == mediaYes && !documentedMediaTypes[mediaType] {
		return mediaUnknown
	}
	return support
}

func claudeAcceptsMedia(name string, kind mediaKind) mediaSupport {
	// Claude takes no audio, whatever the model.
	if kind == mediaAudio {
		return mediaNo
	}
	if !strings.HasPrefix(name, "claude-") {
		return mediaUnknown
	}
	if strings.HasPrefix(name, "claude-2") || strings.HasPrefix(name, "claude-instant") {
		return mediaNo
	}
	major, minor, ok := claudeVersion(name)
	if !ok {
		return mediaUnknown
	}
	// Documents beyond images arrived with Claude 3.5.
	needMajor, needMinor := 3, 0
	if kind == mediaPDF || kind == mediaOther {
		needMajor, needMinor = 3, 5
	}
	if major > needMajor || (major == needMajor && minor >= needMinor) {
		return mediaYes
	}
	return mediaNo
}

// claudeVersion reads the (major, minor) version in a Claude id:
// claude-3-5-sonnet-20241022 is 3.5, claude-3-opus-20240229 is 3.0,
// claude-sonnet-4-6 is 4.6.
func claudeVersion(name string) (int, int, bool) {
	rest := strings.TrimPrefix(name, "claude-")
	var numbers []int
	for _, token := range strings.Split(rest, "-") {
		if claudeVersionPart.MatchString(token) {
			number, _ := strconv.Atoi(token)
			numbers = append(numbers, number)
			if len(numbers) == 2 {
				break
			}
		} else if len(numbers) > 0 {
			break
		}
	}
	switch len(numbers) {
	case 1:
		return numbers[0], 0, true
	case 2:
		return numbers[0], numbers[1], true
	}
	return 0, 0, false
}

func openAIAcceptsMedia(provider mediaProvider, name string, kind mediaKind, mediaType string) mediaSupport {
	knownFamily := strings.HasPrefix(name, "gpt-") || isOpenAIReasoningModel(name)
	if kind == mediaAudio {
		// Chat's input_audio part names its format, and takes only these two.
		if mediaType != "audio/wav" && mediaType != "audio/mpeg" {
			return mediaNo
		}
		// Audio input goes only to the audio models, on Chat Completions.
		switch {
		case provider == mediaOpenAIChat && strings.Contains(name, "-audio"):
			return mediaYes
		case knownFamily, provider == mediaOpenAIResponses:
			return mediaNo
		}
		return mediaUnknown
	}
	textOnly := strings.HasPrefix(name, "gpt-3.5") ||
		name == "gpt-4" ||
		strings.HasPrefix(name, "gpt-4-0") ||
		strings.HasPrefix(name, "o1-mini") ||
		strings.HasPrefix(name, "o3-mini") ||
		strings.Contains(name, "-audio")
	if textOnly {
		return mediaNo
	}
	vision := strings.HasPrefix(name, "gpt-4o") ||
		strings.HasPrefix(name, "gpt-4.1") ||
		strings.HasPrefix(name, "gpt-4-turbo") ||
		(isOpenAIReasoningModel(name) && strings.HasPrefix(name, "gpt-")) ||
		name == "o1" ||
		strings.HasPrefix(name, "o1-2") ||
		strings.HasPrefix(name, "o3") ||
		strings.HasPrefix(name, "o4")
	if vision {
		return mediaYes
	}
	return mediaUnknown
}
