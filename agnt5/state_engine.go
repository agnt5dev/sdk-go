package agnt5

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	stateEntityType = "state"
	stateEntityKey  = "kv"

	// The runtime sets this on a run: "project", or the id of an environment
	// that keeps its own saved data.
	savedDataMetadataKey = "agnt5.saved_data"
)

type engineStateStore struct {
	client    pb.EngineServiceClient
	projectID string
	mu        sync.Mutex
	cache     map[string]engineStateCacheEntry
	causal    bool
	// updating lets the invocation's writes go one at a time. Each replaces all
	// the values of a scope, so writes made at the same time, as by tool calls
	// that run together, would be refused as conflicts.
	updating turns
}

type engineStateCacheEntry struct {
	stateJSON []byte
	version   int64
	expires   time.Time
}

type stateWriteAuthority struct {
	runID           string
	workerID        string
	workerSessionID string
	session         *pullSession // nil when the job didn't come from a poll
	leaseID         string
	attempt         uint32
	operationID     string
}

const engineStateReadYourWriteTTL = 500 * time.Millisecond

func newEngineStateStore(client pb.EngineServiceClient, projectID string) StateStore {
	if client == nil {
		return nil
	}
	return &engineStateStore{client: client, projectID: projectID, cache: make(map[string]engineStateCacheEntry)}
}

// Keep read/write version floors for one invocation, sharing only transport.
// Completed workflows must not leave their state in a worker-wide cache.
func (s *engineStateStore) forInvocation() StateStore {
	return &engineStateStore{client: s.client, projectID: s.projectID,
		cache: make(map[string]engineStateCacheEntry), causal: true, updating: make(turns, 1)}
}

func (s *engineStateStore) Get(ctx context.Context, scope StateScope, namespace, key string) (any, bool, error) {
	values, _, err := s.load(ctx, scope, namespace)
	if err != nil {
		return nil, false, err
	}
	value, ok := values[key]
	return value, ok, nil
}

func (s *engineStateStore) Set(ctx context.Context, scope StateScope, namespace, key string, value any) error {
	if key == "" {
		return errors.New("agnt5: state key is required")
	}
	return s.update(ctx, scope, namespace, func(values map[string]any) {
		values[key] = value
	})
}

func (s *engineStateStore) Delete(ctx context.Context, scope StateScope, namespace, key string) error {
	return s.update(ctx, scope, namespace, func(values map[string]any) {
		delete(values, key)
	})
}

func (s *engineStateStore) List(ctx context.Context, scope StateScope, namespace string) (map[string]any, error) {
	values, _, err := s.load(ctx, scope, namespace)
	if err != nil {
		return nil, err
	}
	return cloneAnyMap(values), nil
}

func (s *engineStateStore) update(ctx context.Context, scope StateScope, namespace string, mutate func(map[string]any)) error {
	authority, err := stateWriteAuthorityFromContext(ctx, scope, namespace)
	if err != nil {
		return err
	}
	done, err := s.updating.take(ctx)
	if err != nil {
		return err
	}
	defer done()
	var lastErr error
	var request *pb.PutEntityStateRequest
	var values map[string]any
	ambiguous := false
	for attempt := 0; attempt < 3; attempt++ {
		if request == nil {
			var version int64
			values, version, err = s.load(ctx, scope, namespace)
			if err != nil {
				return err
			}
			mutate(values)
			payload, err := json.Marshal(values)
			if err != nil {
				return err
			}
			request = &pb.PutEntityStateRequest{
				ProjectId: s.projectID, EntityType: stateEntityType, EntityKey: stateEntityKey,
				Scope: string(scope), ScopeId: namespace, StateJson: payload, ExpectedVersion: version,
			}
			if authority.runID != "" {
				request.RunId = authority.runID
				request.WorkerId = authority.workerID
				request.WorkerSessionId = authority.workerSessionID
				request.LeaseId = authority.leaseID
				request.Attempt = &authority.attempt
				request.OperationId = authority.operationID
			}
		}
		// The worker may have moved to a new session since this write began. The
		// runtime knows a repeated write by its operation ID, not its session.
		if session := authority.session; session != nil && session.current() != request.GetWorkerSessionId() {
			request = proto.Clone(request).(*pb.PutEntityStateRequest)
			request.WorkerSessionId = session.current()
		}
		resp, err := s.client.PutEntityState(ctx, request)
		if err == nil {
			s.storeCached(ctx, scope, namespace, request.StateJson, resp.GetNewVersion())
			return nil
		}
		lastErr = err
		if !ambiguous && status.Code(err) == codes.FailedPrecondition &&
			strings.HasPrefix(status.Convert(err).Message(), "version conflict:") {
			// This attempt definitely wrote nothing. Refresh before rebasing.
			s.expireCached(ctx, scope, namespace)
			request = nil
		} else if authority.session != nil && isExpiredSessionRefusal(err) {
			// Refused before anything was written. If this write is the first to
			// notice, get the new session here, as a completion does.
			_ = authority.session.refresh(ctx, request.GetWorkerSessionId())
		} else {
			// An accepted response may have been lost. Retry the same operation,
			// payload, expected version and fence even if later routing fails.
			ambiguous = true
		}
		if attempt == 2 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt+1) * 25 * time.Millisecond):
		}
	}
	return lastErr
}

func stateRunFromContext(ctx context.Context) *Context {
	if ctx == nil {
		return nil
	}
	runCtx, _ := ctx.Value(stateAuthorityContextKey).(*Context)
	return runCtx
}

// stateAuthorityFromContext names the run ctx belongs to and the worker's
// claim on it. ok is false when the job carries no complete claim, such as one
// that didn't come from a poll.
func stateAuthorityFromContext(ctx context.Context) (authority stateWriteAuthority, ok bool) {
	runCtx := stateRunFromContext(ctx)
	if runCtx == nil {
		return stateWriteAuthority{}, false
	}
	workerID := runCtx.Metadata("worker_id")
	// Unlike a durable step, a state call needs the session to be active, so
	// it names the one the worker holds now, not the one the job came on.
	workerSessionID := runCtx.Metadata("worker_session_id")
	session := pullSessionFromContext(ctx)
	if workerSessionID == "" {
		session = nil
	}
	if session != nil {
		workerSessionID = session.current()
	}
	// State authority belongs to the run lease, independently of a nested
	// handler's activation retry attempt.
	if runCtx.RunID() == "" || workerID == "" || workerSessionID == "" ||
		runCtx.LeaseID() == "" || runCtx.invocation.Attempt < 0 {
		return stateWriteAuthority{}, false
	}
	return stateWriteAuthority{
		runID:           runCtx.RunID(),
		workerID:        workerID,
		workerSessionID: workerSessionID,
		session:         session,
		leaseID:         runCtx.LeaseID(),
		attempt:         uint32(runCtx.invocation.Attempt),
	}, true
}

func stateWriteAuthorityFromContext(ctx context.Context, scope StateScope, namespace string) (stateWriteAuthority, error) {
	runCtx := stateRunFromContext(ctx)
	if runCtx == nil {
		return stateWriteAuthority{}, nil
	}
	if scope == StateScopeRun && (namespace == "" || runCtx.RunID() != namespace) {
		return stateWriteAuthority{}, errors.New("agnt5: run-scoped state namespace does not match the active run")
	}
	authority, ok := stateAuthorityFromContext(ctx)
	if !ok {
		if scope != StateScopeRun {
			// Without a claim to show, write as before and let the runtime decide.
			return stateWriteAuthority{}, nil
		}
		if runCtx.invocation.Attempt < 0 {
			return stateWriteAuthority{}, errors.New("agnt5: run-scoped state write has a negative attempt")
		}
		return stateWriteAuthority{}, errors.New("agnt5: run-scoped state write is missing parked-poll authority")
	}
	authority.operationID = newCorrelationID("state")
	return authority, nil
}

// fetch reads the stored state, naming the run it is for. An older runtime
// ignores the run.
func (s *engineStateStore) fetch(ctx context.Context, scope StateScope, namespace string) (*pb.GetEntityStateResponse, error) {
	request := &pb.GetEntityStateRequest{
		ProjectId:  s.projectID,
		EntityType: stateEntityType,
		EntityKey:  stateEntityKey,
		Scope:      string(scope),
		ScopeId:    namespace,
	}
	authority, ok := stateAuthorityFromContext(ctx)
	if ok {
		request.RunId = authority.runID
		request.WorkerId = authority.workerID
		request.WorkerSessionId = authority.workerSessionID
		request.LeaseId = authority.leaseID
		request.Attempt = &authority.attempt
	}
	resp, err := s.client.GetEntityState(ctx, request)
	if err != nil && authority.session != nil && isExpiredSessionRefusal(err) {
		// The session ended while the job ran. Read once more on the new one.
		if authority.session.refresh(ctx, request.GetWorkerSessionId()) != nil {
			return nil, err
		}
		request = proto.Clone(request).(*pb.GetEntityStateRequest)
		request.WorkerSessionId = authority.session.current()
		resp, err = s.client.GetEntityState(ctx, request)
	}
	return resp, err
}

func (s *engineStateStore) load(ctx context.Context, scope StateScope, namespace string) (map[string]any, int64, error) {
	if s == nil || s.client == nil {
		return nil, 0, errors.New("agnt5: nil engine state store")
	}
	if s.projectID == "" {
		return nil, 0, errors.New("agnt5: project id is required for runtime-backed state")
	}
	if values, version, ok, err := s.loadCached(ctx, scope, namespace); ok || err != nil {
		return values, version, err
	}
	resp, err := s.fetch(ctx, scope, namespace)
	if err != nil {
		return nil, 0, err
	}
	if s.causal {
		// Expiry asks the projection for fresh state; it cannot revoke evidence
		// of a newer state already acknowledged or observed in this invocation.
		s.mu.Lock()
		entry, ok := s.cache[stateCacheKey(ctx, scope, namespace)]
		s.mu.Unlock()
		if ok && entry.version > resp.GetVersion() {
			s.storeCached(ctx, scope, namespace, entry.stateJSON, entry.version)
			values, err := decodeStateValues(entry.stateJSON)
			return values, entry.version, err
		}
	}
	payload := resp.GetStateJson()
	if !resp.GetFound() || len(resp.GetStateJson()) == 0 {
		payload = []byte(`{}`)
	}
	values, err := decodeStateValues(payload)
	if err != nil {
		return nil, 0, err
	}
	if s.causal {
		s.storeCached(ctx, scope, namespace, payload, resp.GetVersion())
	}
	return values, resp.GetVersion(), nil
}

// stateCacheKey keeps environments apart in a store that outlives one run. A
// reset gives the same worker's next run a new, empty environment.
func stateCacheKey(ctx context.Context, scope StateScope, namespace string) string {
	environment := ""
	if runCtx := stateRunFromContext(ctx); runCtx != nil {
		environment = runCtx.Metadata(savedDataMetadataKey)
	}
	return stateStoreKey(scope, namespace, environment)
}

func decodeStateValues(payload []byte) (map[string]any, error) {
	var values map[string]any
	if err := json.Unmarshal(payload, &values); err != nil {
		return nil, err
	}
	if values == nil {
		values = map[string]any{}
	}
	return values, nil
}

func (s *engineStateStore) expireCached(ctx context.Context, scope StateScope, namespace string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := stateCacheKey(ctx, scope, namespace)
	if entry, ok := s.cache[key]; ok {
		entry.expires = time.Time{}
		s.cache[key] = entry
	}
}

func (s *engineStateStore) loadCached(ctx context.Context, scope StateScope, namespace string) (map[string]any, int64, bool, error) {
	s.mu.Lock()
	entry, ok := s.cache[stateCacheKey(ctx, scope, namespace)]
	if !ok || time.Now().After(entry.expires) {
		if !s.causal {
			delete(s.cache, stateCacheKey(ctx, scope, namespace))
		}
		s.mu.Unlock()
		return nil, 0, false, nil
	}
	s.mu.Unlock()
	values, err := decodeStateValues(entry.stateJSON)
	return values, entry.version, true, err
}

func (s *engineStateStore) storeCached(ctx context.Context, scope StateScope, namespace string, payload []byte, version int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if current, ok := s.cache[stateCacheKey(ctx, scope, namespace)]; ok && current.version > version {
		return
	}
	s.cache[stateCacheKey(ctx, scope, namespace)] = engineStateCacheEntry{
		stateJSON: cloneBytes(payload), version: version, expires: time.Now().Add(engineStateReadYourWriteTTL),
	}
}
