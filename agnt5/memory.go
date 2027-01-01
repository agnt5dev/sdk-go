package agnt5

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// MemoryScope identifies a memory namespace.
type MemoryScope string

const (
	MemoryScopeRun     MemoryScope = "run"
	MemoryScopeSession MemoryScope = "session"
	MemoryScopeUser    MemoryScope = "user"
	MemoryScopeGlobal  MemoryScope = "global"
)

var (
	// ErrMemoryUserIDRequired means user-scoped memory was accessed without a user ID.
	ErrMemoryUserIDRequired = errors.New("agnt5: user-scoped memory requires user_id")
	// ErrMemorySessionIDRequired means session-scoped memory was accessed without a session ID.
	ErrMemorySessionIDRequired = errors.New("agnt5: session-scoped memory requires session_id")
)

// MemoryContext carries scope identifiers for memory access.
type MemoryContext struct {
	RunID     string
	SessionID string
	UserID    string
}

// MemoryMessage is one conversation memory message.
type MemoryMessage struct {
	Role      string         `json:"role"`
	Content   string         `json:"content"`
	Metadata  map[string]any `json:"metadata,omitempty"`
	CreatedAt time.Time      `json:"created_at"`
}

// MemoryResult is returned from memory search APIs.
type MemoryResult struct {
	Key      string         `json:"key"`
	Value    any            `json:"value"`
	Score    float64        `json:"score,omitempty"`
	Metadata map[string]any `json:"metadata,omitempty"`
}

// MemoryAccessor provides scoped memory helpers.
type MemoryAccessor struct {
	store StateStore
	ctx   MemoryContext
	// appending keeps messages that are appended at the same time, as by tool
	// calls that run together, from replacing each other.
	appending turns
}

var defaultMemoryStore StateStore = defaultStateStore

// NewMemoryAccessor constructs a memory accessor.
func NewMemoryAccessor(store StateStore, ctx MemoryContext) *MemoryAccessor {
	if store == nil {
		store = defaultMemoryStore
	}
	return &MemoryAccessor{store: store, ctx: ctx, appending: make(turns, 1)}
}

// KV returns key/value memory for a scope. User and session scopes require their
// matching MemoryContext identifier; operations return ErrMemoryUserIDRequired or
// ErrMemorySessionIDRequired before accessing storage when that identifier is missing.
func (m *MemoryAccessor) KV(scope MemoryScope) *KVMemory {
	namespace, err := m.namespace(scope)
	if err != nil {
		return &KVMemory{scopeErr: err}
	}
	return &KVMemory{state: NewStateManager(m.store, stateScopeFromMemory(scope), namespace)}
}

// Working returns session-scoped working memory. Operations require a SessionID.
func (m *MemoryAccessor) Working() *WorkingMemory {
	return &WorkingMemory{kv: m.KV(MemoryScopeSession)}
}

// Conversation returns session-scoped conversation memory. Operations require a SessionID.
func (m *MemoryAccessor) Conversation() *ConversationMemory {
	return &ConversationMemory{kv: m.KV(MemoryScopeSession), appending: m.appending}
}

func (m *MemoryAccessor) namespace(scope MemoryScope) (string, error) {
	switch scope {
	case MemoryScopeGlobal:
		return "global", nil
	case MemoryScopeUser:
		if m.ctx.UserID == "" {
			return "", ErrMemoryUserIDRequired
		}
		return m.ctx.UserID, nil
	case MemoryScopeSession:
		if m.ctx.SessionID == "" {
			return "", ErrMemorySessionIDRequired
		}
		return m.ctx.SessionID, nil
	}
	return m.ctx.RunID, nil
}

func stateScopeFromMemory(scope MemoryScope) StateScope {
	switch scope {
	case MemoryScopeGlobal:
		return StateScopeGlobal
	case MemoryScopeUser:
		return StateScopeUser
	case MemoryScopeSession:
		return StateScopeSession
	default:
		return StateScopeRun
	}
}

// KVMemory stores arbitrary values by key.
type KVMemory struct {
	state    *StateManager
	scopeErr error
}

func (m *KVMemory) Get(ctx context.Context, key string) (any, error) {
	if m.scopeErr != nil {
		return nil, m.scopeErr
	}
	return m.state.Get(ctx, key)
}

func (m *KVMemory) Set(ctx context.Context, key string, value any) error {
	if m.scopeErr != nil {
		return m.scopeErr
	}
	return m.state.Set(ctx, key, value)
}

func (m *KVMemory) Delete(ctx context.Context, key string) error {
	if m.scopeErr != nil {
		return m.scopeErr
	}
	return m.state.Delete(ctx, key)
}

func (m *KVMemory) List(ctx context.Context) (map[string]any, error) {
	if m.scopeErr != nil {
		return nil, m.scopeErr
	}
	return m.state.List(ctx)
}

// WorkingMemory stores a single session working-memory document.
type WorkingMemory struct {
	kv *KVMemory
}

func (m *WorkingMemory) Get(ctx context.Context) (string, error) {
	value, err := m.kv.Get(ctx, "working")
	if err != nil {
		return "", err
	}
	text, ok := value.(string)
	if !ok {
		return "", ErrStateNotFound
	}
	return text, nil
}

func (m *WorkingMemory) Set(ctx context.Context, value string) error {
	return m.kv.Set(ctx, "working", value)
}

// ConversationMemory stores append-only chat messages.
type ConversationMemory struct {
	kv        *KVMemory
	appending turns
}

func (m *ConversationMemory) Append(ctx context.Context, message MemoryMessage) error {
	if message.CreatedAt.IsZero() {
		message.CreatedAt = time.Now().UTC()
	}
	done, err := m.appending.take(ctx)
	if err != nil {
		return err
	}
	defer done()
	value, err := m.kv.Get(ctx, "conversation")
	if err != nil && !errors.Is(err, ErrStateNotFound) {
		return err
	}
	messages, err := decodeMemoryMessages(value)
	if err != nil {
		return err
	}
	messages = append(messages, message)
	return m.kv.Set(ctx, "conversation", messages)
}

func (m *ConversationMemory) Messages(ctx context.Context) ([]MemoryMessage, error) {
	value, err := m.kv.Get(ctx, "conversation")
	if errors.Is(err, ErrStateNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return decodeMemoryMessages(value)
}

func decodeMemoryMessages(value any) ([]MemoryMessage, error) {
	if value == nil {
		return nil, nil
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var messages []MemoryMessage
	if err := json.Unmarshal(payload, &messages); err != nil {
		return nil, err
	}
	return messages, nil
}
