package agnt5

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const pullSessionRefreshTimeout = 3 * time.Second

var errPullSessionNotRefreshable = errors.New("agnt5: pull worker session cannot be replaced")

// pullSession is the worker session a pull worker holds now. A session's token
// expires after an hour, and the runtime lets a worker's newer session finish
// the leases of its older one, so jobs that outlive a session carry on under
// the next one instead of being cancelled with it.
type pullSession struct {
	// register asks the runtime for a new session. Nil keeps the first one.
	register func(context.Context) (*pb.RegisterWorkerSessionResponse, error)
	// refreshing admits one registration at a time.
	refreshing chan struct{}

	mu               sync.RWMutex
	id               string
	leaseRevocations bool
	commitsRunStart  bool
}

func newPullSession(id string, register func(context.Context) (*pb.RegisterWorkerSessionResponse, error)) *pullSession {
	return &pullSession{id: id, register: register, refreshing: make(chan struct{}, 1)}
}

func (s *pullSession) current() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.id
}

// offersLeaseRevocations reports whether the runtime names revoked runs on
// this session's polls.
func (s *pullSession) offersLeaseRevocations() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.leaseRevocations
}

// commitsRunStarts reports whether jobs under this session commit their
// run.started before user code runs.
func (s *pullSession) commitsRunStarts() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.commitsRunStart
}

func (s *pullSession) adopt(response *pb.RegisterWorkerSessionResponse) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.id = response.GetWorkerSessionId()
	s.leaseRevocations = stringSliceContains(response.GetSupportedProtocolCapabilities(), leaseRevocationsV1Capability)
	s.commitsRunStart = runStartCommits(runStartModeFromEnv(), runStartedOnReceiptCapability, response.GetSupportedProtocolCapabilities())
}

// refresh replaces observed, the session the runtime refused, unless another
// caller already has.
func (s *pullSession) refresh(ctx context.Context, observed string) error {
	if s.register == nil {
		return errPullSessionNotRefreshable
	}
	select {
	case s.refreshing <- struct{}{}:
		defer func() { <-s.refreshing }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if s.current() != observed {
		return nil
	}
	registerCtx, cancel := context.WithTimeout(ctx, pullSessionRefreshTimeout)
	defer cancel()
	response, err := s.register(registerCtx)
	if err != nil {
		return err
	}
	s.adopt(response)
	return nil
}

// registerPullSession registers a worker session and takes on the protocol
// capabilities the runtime negotiated for it.
func (w *Worker) registerPullSession(ctx context.Context, client pb.EngineServiceClient, config pullSlotConfig) (*pb.RegisterWorkerSessionResponse, error) {
	response, err := client.RegisterWorkerSession(ctx, w.registerWorkerSessionRequest(config))
	if err != nil {
		return nil, fmt.Errorf("agnt5: register pull worker session: %w", err)
	}
	if response.GetWorkerSessionId() == "" {
		return nil, errors.New("agnt5: register pull worker session returned empty session id")
	}
	if err := w.applyProtocolNegotiation(
		response.GetSupportedProtocolCapabilities(),
		response.GetRequiredProtocolCapabilities(),
	); err != nil {
		return nil, err
	}
	return response, nil
}

// isTransientSessionRefreshFailure reports whether a later registration on the
// same connection may succeed. Anything else needs the worker to reconnect.
func isTransientSessionRefreshFailure(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted:
		return true
	default:
		return errors.Is(err, context.DeadlineExceeded)
	}
}

// isExpiredSessionRefusal reports whether the runtime refused a call because
// its worker session can no longer be used, which a new session fixes. Other
// permission errors, such as a lease the worker doesn't own, stay errors. Keep
// the fragments in sync with the runtime's worker session validation.
func isExpiredSessionRefusal(err error) bool {
	if !isSessionRegistrationRejection(err) {
		return false
	}
	message := strings.ToLower(err.Error())
	for _, fragment := range []string{
		"worker session is not active",
		"worker session is superseded or inactive",
		"worker session route is not available at this edge",
		"worker session token is malformed",
		"worker session token signature is invalid",
		"worker session token identity does not match",
		"worker session token scope is invalid",
		"worker session token is expired",
	} {
		if strings.Contains(message, fragment) {
			return true
		}
	}
	return false
}

type pullSessionContextKey struct{}

func withPullSession(ctx context.Context, session *pullSession) context.Context {
	return context.WithValue(ctx, pullSessionContextKey{}, session)
}

func pullSessionFromContext(ctx context.Context) *pullSession {
	session, _ := ctx.Value(pullSessionContextKey{}).(*pullSession)
	return session
}
