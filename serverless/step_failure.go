package serverless

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"unicode/utf8"
)

const (
	maxSavedErrors    = 32
	maxSavedFieldText = 1 << 10
	maxSavedMessage   = 4 << 10
)

// savedFailure is the error a step ended with, as a resumed run gets it. It has
// the error's own text, and matches the same targets in errors.Is and
// errors.As as far as the saved parts tell.
type savedFailure struct {
	Message string `json:"message"`
	// Errors holds the error and the ones it wraps, outermost first.
	Errors []savedError `json:"errors"`
	// TimedOut keeps the answer of a Timeout method, as net.Error has.
	TimedOut bool `json:"timed_out,omitempty"`
	// Unsure is set when an error decides for itself what it matches, in an Is
	// or As method, and what it would answer isn't known. Also when an error's
	// text holds a secret, so that errors.Is can't match it.
	Unsure bool `json:"unsure,omitempty"`

	step   string
	warned sync.Once
}

// warn says once that the workflow may not get the answer it got before.
func (f *savedFailure) warn() {
	f.warned.Do(func() {
		slog.Warn("AGNT5 serverless: a step failed before this run was resumed, with an error that can't be restored in full, so a check on it may not match now", "step", f.step)
	})
}

// knownErrors are matched by errors that say so in an Is method of their own,
// such as an HTTP client's timeout or a missing file.
var knownErrors = []error{context.DeadlineExceeded, context.Canceled, os.ErrDeadlineExceeded, fs.ErrNotExist, fs.ErrExist, fs.ErrPermission, errors.ErrUnsupported}

// The Is methods in these packages match only errors listed in knownErrors.
var knownPackages = map[string]bool{"net": true, "net/http": true, "syscall": true}

// savedTimeout also matches interfaces such as net.Error.
type savedTimeout struct{ *savedFailure }

func (savedTimeout) Timeout() bool   { return true }
func (savedTimeout) Temporary() bool { return true }

func (f *savedFailure) restored(step string) error {
	f.step = step
	if f.Unsure {
		f.warn()
	}
	if f.TimedOut {
		return savedTimeout{f}
	}
	return f
}

type savedError struct {
	Type string `json:"type"`
	// Text is a digest. An error can leave what it wraps out of its message, so
	// the text of an inner error isn't saved. It is empty when the text holds a
	// secret, because a digest of a short text can be guessed.
	Text string `json:"text,omitempty"`
	// Fields holds the simple exported fields, by their Go names.
	Fields map[string]json.RawMessage `json:"fields,omitempty"`
}

func saveFailure(err error) *savedFailure {
	message, _ := errorText(err)
	failure := &savedFailure{Message: cutText(redactText(message), maxSavedMessage)}
	failure.add(err)
	for _, known := range knownErrors {
		if errors.Is(err, known) {
			failure.add(known)
		}
	}
	var timeout interface{ Timeout() bool }
	failure.TimedOut = errors.As(err, &timeout) && timeout.Timeout()
	return failure
}

func (f *savedFailure) add(err error) {
	if err == nil || len(f.Errors) == maxSavedErrors {
		return
	}
	if timeout, ok := err.(savedTimeout); ok {
		err = timeout.savedFailure
	}
	if earlier, ok := err.(*savedFailure); ok {
		// A step that returned a failure it got from another step.
		f.Unsure = f.Unsure || earlier.Unsure
		f.Errors = append(f.Errors, earlier.Errors[:min(len(earlier.Errors), maxSavedErrors-len(f.Errors))]...)
		return
	}
	link := savedError{Type: typeName(reflect.TypeOf(err)), Fields: simpleFields(err)}
	if text, ok := errorText(err); ok && redactText(text) == text {
		link.Text = digest(text)
	} else if ok {
		f.Unsure = true
	}
	f.Errors = append(f.Errors, link)
	_, is := err.(interface{ Is(error) bool })
	_, as := err.(interface{ As(any) bool })
	if (is || as) && !knownPackages[packageOf(err)] {
		f.Unsure = true
	}
	switch wrapper := err.(type) {
	case interface{ Unwrap() error }:
		f.add(wrapper.Unwrap())
	case interface{ Unwrap() []error }:
		for _, inner := range wrapper.Unwrap() {
			f.add(inner)
		}
	}
}

func (f *savedFailure) Error() string { return f.Message }

// Is matches an error of the same type with the same text. A sentinel made by
// errors.New is another value in this process, so nothing else can tell it.
func (f *savedFailure) Is(target error) bool {
	text, ok := errorText(target)
	if !ok {
		return false
	}
	name, sum := typeName(reflect.TypeOf(target)), digest(text)
	for _, link := range f.Errors {
		if link.Type == name && link.Text == sum {
			return true
		}
	}
	return false
}

// As fills the target from the saved fields of the first error of its type.
func (f *savedFailure) As(target any) bool {
	value := reflect.ValueOf(target).Elem()
	name := typeName(value.Type())
	for _, link := range f.Errors {
		if link.Type != name {
			continue
		}
		restored := reflect.New(value.Type()).Elem()
		fields := restored
		if restored.Kind() == reflect.Pointer {
			restored.Set(reflect.New(restored.Type().Elem()))
			fields = restored.Elem()
		}
		for name, raw := range link.Fields {
			field := fields
			if name != "" && fields.Kind() == reflect.Struct {
				field = fields.FieldByName(name)
			}
			if field.IsValid() && field.CanSet() {
				_ = json.Unmarshal(raw, field.Addr().Interface())
			}
		}
		if err, ok := restored.Interface().(error); ok && fields.Kind() == reflect.Struct {
			// The method may read a field that wasn't saved, and would end every
			// resume with a panic. The fields stay empty otherwise, for code
			// that asks whether they are.
			if _, ok := errorText(err); !ok {
				f.fillEmptyFields(fields)
				if _, ok := errorText(restored.Interface().(error)); !ok {
					f.warn()
				}
			}
		}
		value.Set(restored)
		return true
	}
	return false
}

// fillEmptyFields sets the exported fields an Error method can't do without.
func (f *savedFailure) fillEmptyFields(fields reflect.Value) {
	for i := range fields.NumField() {
		field := fields.Field(i)
		switch {
		case !field.CanSet():
		case field.Type() == reflect.TypeFor[error]() && field.IsNil():
			field.Set(reflect.ValueOf(errors.New(f.Message)))
		case field.Kind() == reflect.Pointer && field.IsNil() && field.Type().Elem().Kind() == reflect.Struct:
			field.Set(reflect.New(field.Type().Elem()))
		}
	}
}

// errorText is the error's text, unless its Error method panics.
func errorText(err error) (text string, ok bool) {
	defer func() {
		if recover() != nil {
			text, ok = "", false
		}
	}()
	return err.Error(), true
}

// simpleFields returns the error's own exported fields that hold text, a number
// or a boolean. An error can carry a whole request with its headers, and the
// checkpoint is part of the run's record, so nothing else is saved. An error
// that is itself such a value is under the empty name.
func simpleFields(err error) map[string]json.RawMessage {
	value := reflect.ValueOf(err)
	if value.Kind() == reflect.Pointer {
		value = value.Elem()
	}
	fields := map[string]json.RawMessage{}
	add := func(name, label string, value reflect.Value) {
		if raw := simpleValue(value); raw != nil && !namesSecret(name) && !namesSecret(label) {
			fields[name] = raw
		}
	}
	if !value.IsValid() || value.Kind() != reflect.Struct {
		if value.IsValid() {
			add("", value.Type().Name(), value)
		}
		return fields
	}
	for i := range value.NumField() {
		field := value.Type().Field(i)
		label, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if field.IsExported() && !field.Anonymous && label != "-" {
			add(field.Name, label, value.Field(i))
		}
	}
	return fields
}

// simpleValue is the value as JSON, or nil when it isn't text, a number or a
// boolean. Text loses the secrets it shows, and long text is cut.
func simpleValue(value reflect.Value) json.RawMessage {
	switch value.Kind() {
	case reflect.String, reflect.Bool, reflect.Float32, reflect.Float64,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
	default:
		return nil
	}
	raw, err := json.Marshal(value.Interface())
	if err != nil || len(raw) == 0 || raw[0] == '{' || raw[0] == '[' {
		return nil
	}
	var text string
	if json.Unmarshal(raw, &text) == nil {
		raw, _ = json.Marshal(cutText(redactText(text), maxSavedFieldText))
	}
	return raw
}

// cutText keeps at most limit bytes, and whole characters. An error can show raw
// data, which may not be text at all.
func cutText(text string, limit int) string {
	text = strings.ToValidUTF8(text, "\uFFFD")
	if len(text) <= limit {
		return text
	}
	for !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit]
}

var (
	secretPart = regexp.MustCompile(`(?i)token|secret|password|authorization|cookie|credential|signature|apikey`)
	// Words of a name: "APIKey" is "API" and "Key", and "monkey" is one word.
	wordStart = regexp.MustCompile(`([a-z0-9])([A-Z])|([A-Z])([A-Z][a-z])`)
	keyWord   = regexp.MustCompile(`(?i)(^|[^a-z])(key|sig)($|[^a-z])`)
)

// namesSecret reports whether a field's name suggests that it holds a secret.
func namesSecret(name string) bool {
	return secretPart.MatchString(name) || keyWord.MatchString(wordStart.ReplaceAllString(name, "${1}${3}_${2}${4}"))
}

const redacted = "REDACTED"

var (
	headerStart = regexp.MustCompile(`([A-Za-z0-9_-]+)["']?:[ \t]*`)
	headerName  = regexp.MustCompile(`(?i)^(proxy-)?authorization$|^(set-)?cookie$`)
	// All that is between the quotes or brackets, and the rest of the line
	// without them.
	headerValue = regexp.MustCompile(`^(?:"[^"\\]*(?:\\[\s\S][^"\\]*)*"?|'[^'\\]*(?:\\[\s\S][^'\\]*)*'?|\[[^\]]*\]?|[^ \t\r\n][^\r\n]*)`)
	queryStart  = regexp.MustCompile(`[?&;#]([^ \t\r\n=&?;#]+)=`)
	queryValue  = regexp.MustCompile(`^[^ \t\r\n&;#"<>]+`)
	urlUserInfo = regexp.MustCompile(`://[^ \t\r\n/?#"]*@`)
	authScheme  = regexp.MustCompile(`(?i)(?:bearer|basic)[ \t\r\n]+([A-Za-z0-9._~+/=-]+)`)
	// An ordinary word can follow the scheme, as in "missing bearer token".
	credentialText = regexp.MustCompile(`[0-9_~+/=]|[a-z][A-Z]|.{20}`)
)

// redactText hides the secrets that error texts commonly show: the user info in
// a URL, a query parameter or a header whose name suggests a secret, and the
// token after "Bearer" or "Basic". It doesn't know every secret. The rules are
// the same in every AGNT5 SDK.
func redactText(text string) string {
	text = redactNamed(text, headerStart, headerValue, headerNamesSecret)
	text = authScheme.ReplaceAllStringFunc(text, func(match string) string {
		token := authScheme.FindStringSubmatch(match)[1]
		if !credentialText.MatchString(token) {
			return match
		}
		return strings.TrimSuffix(match, token) + redacted
	})
	text = urlUserInfo.ReplaceAllString(text, "://"+redacted+"@")
	return redactNamed(text, queryStart, queryValue, func(name string) bool {
		if decoded, err := url.QueryUnescape(name); err == nil {
			name = decoded
		}
		return namesSecret(name)
	})
}

// redactNamed redacts the value after each name that is secret. What follows
// another name is searched too, as in "request failed: X-Api-Key: ...".
func redactNamed(text string, start, value *regexp.Regexp, secret func(name string) bool) string {
	var out strings.Builder
	for {
		at := start.FindStringSubmatchIndex(text)
		if at == nil {
			out.WriteString(text)
			return out.String()
		}
		out.WriteString(text[:at[1]])
		name := text[at[2]:at[3]]
		text = text[at[1]:]
		if !secret(name) {
			continue
		}
		found := value.FindString(text)
		out.WriteString(redactValue(found))
		text = text[len(found):]
	}
}

// headerNamesSecret tells a header from a word before a colon, as in "invalid
// api key: check the settings", by its hyphen.
func headerNamesSecret(name string) bool {
	return headerName.MatchString(name) || strings.Contains(name, "-") && namesSecret(name)
}

// redactValue keeps the quotes or brackets around the value.
func redactValue(value string) string {
	if value == "" {
		return value
	}
	end, enclosed := map[byte]string{'"': `"`, '\'': `'`, '[': `]`}[value[0]]
	if !enclosed {
		return redacted
	}
	inner, closed := strings.CutSuffix(value[1:], end)
	if inner == "" {
		return value
	}
	if !closed {
		end = ""
	}
	return value[:1] + redacted + end
}

func digest(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

func packageOf(err error) string {
	t := reflect.TypeOf(err)
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t.PkgPath()
}

// typeName has the whole package path: two packages can share a last part.
func typeName(t reflect.Type) string {
	if t.Kind() == reflect.Pointer {
		return "*" + typeName(t.Elem())
	}
	if t.PkgPath() == "" {
		return t.String()
	}
	return t.PkgPath() + "." + t.Name()
}
