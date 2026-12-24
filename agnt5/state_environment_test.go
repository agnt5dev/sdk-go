package agnt5

import (
	"context"
	"testing"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var allStateScopes = []StateScope{StateScopeRun, StateScopeSession, StateScopeUser, StateScopeGlobal}

// recordingStateClient keeps every request, and serves only session live when
// that is set.
type recordingStateClient struct {
	pb.EngineServiceClient
	live  string
	reads []*pb.GetEntityStateRequest
	puts  []*pb.PutEntityStateRequest
}

func (c *recordingStateClient) GetEntityState(_ context.Context, r *pb.GetEntityStateRequest, _ ...grpc.CallOption) (*pb.GetEntityStateResponse, error) {
	c.reads = append(c.reads, proto.Clone(r).(*pb.GetEntityStateRequest))
	if c.live != "" && r.GetWorkerSessionId() != c.live {
		return nil, status.Error(codes.PermissionDenied, "worker session is not active")
	}
	return &pb.GetEntityStateResponse{}, nil
}

func (c *recordingStateClient) PutEntityState(_ context.Context, r *pb.PutEntityStateRequest, _ ...grpc.CallOption) (*pb.PutEntityStateResponse, error) {
	c.puts = append(c.puts, proto.Clone(r).(*pb.PutEntityStateRequest))
	return &pb.PutEntityStateResponse{NewVersion: r.GetExpectedVersion() + 1}, nil
}

func stateTestNamespace(scope StateScope) string {
	if scope == StateScopeRun {
		return "run"
	}
	return "alice"
}

func TestStateCallsNameTheirRunInEveryScope(t *testing.T) {
	for _, scope := range allStateScopes {
		client := &recordingStateClient{}
		invocation := stateTestInvocation()
		invocation.Attempt = 2
		ctx := newContext(context.Background(), invocation, nil, "project")
		store := newEngineStateStore(client, "project")
		if err := store.Set(ctx, scope, stateTestNamespace(scope), "key", "value"); err != nil {
			t.Fatalf("%s: %v", scope, err)
		}
		read, put := client.reads[0], client.puts[0]
		if read.GetRunId() != "run" || read.GetWorkerId() != "worker" || read.GetWorkerSessionId() != "session" ||
			read.GetLeaseId() != "lease" || read.Attempt == nil || read.GetAttempt() != 2 {
			t.Fatalf("%s read does not name its run: %v", scope, read)
		}
		if put.GetRunId() != "run" || put.GetWorkerId() != "worker" || put.GetWorkerSessionId() != "session" ||
			put.GetLeaseId() != "lease" || put.Attempt == nil || put.GetAttempt() != 2 || put.GetOperationId() == "" {
			t.Fatalf("%s write does not name its run: %v", scope, put)
		}
	}
}

// A job that didn't come from a poll has no lease to show. Half a claim would
// be refused, so shared state goes out without one, as it always has.
func TestSharedStateWithoutALeaseNamesNoRun(t *testing.T) {
	invocation := stateTestInvocation()
	invocation.LeaseID = ""
	for name, ctx := range map[string]context.Context{
		"no lease": newContext(context.Background(), invocation, nil, "project"),
		"no run":   context.Background(),
	} {
		client := &recordingStateClient{}
		if err := newEngineStateStore(client, "project").Set(ctx, StateScopeUser, "alice", "key", "value"); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		read, put := client.reads[0], client.puts[0]
		if read.GetRunId() != "" || read.GetWorkerId() != "" || read.Attempt != nil {
			t.Fatalf("%s: read claims a run: %v", name, read)
		}
		if put.GetRunId() != "" || put.GetWorkerId() != "" || put.Attempt != nil {
			t.Fatalf("%s: write claims a run: %v", name, put)
		}
	}
}

func TestStateReadOutlivesItsSession(t *testing.T) {
	client := &recordingStateClient{live: "session-2"}
	registrations := 0
	session := newPullSession("session", func(context.Context) (*pb.RegisterWorkerSessionResponse, error) {
		registrations++
		return &pb.RegisterWorkerSessionResponse{WorkerSessionId: "session-2"}, nil
	})
	ctx := newContext(withPullSession(context.Background(), session), stateTestInvocation(), nil, "project")
	if _, _, err := newEngineStateStore(client, "project").Get(ctx, StateScopeUser, "alice", "key"); err != nil {
		t.Fatal(err)
	}
	if registrations != 1 || len(client.reads) != 2 || client.reads[1].GetWorkerSessionId() != "session-2" {
		t.Fatalf("registrations=%d reads=%v", registrations, client.reads)
	}
}

// Resetting a dev session gives it a new, empty environment on the same
// worker. A worker-wide store must not answer from the old one.
func TestStateCacheKeepsEnvironmentsApart(t *testing.T) {
	client := &recordingStateClient{}
	store := newEngineStateStore(client, "project")
	in := func(environment string) *Context {
		invocation := stateTestInvocation()
		invocation.Metadata[savedDataMetadataKey] = environment
		return newContext(context.Background(), invocation, nil, "project")
	}
	before, after := in("environment-1"), in("environment-2")
	if err := store.Set(before, StateScopeUser, "alice", "key", "old"); err != nil {
		t.Fatal(err)
	}
	if value, ok, err := store.Get(before, StateScopeUser, "alice", "key"); err != nil || !ok || value != "old" {
		t.Fatalf("own write not read back: %v %v %v", value, ok, err)
	}
	if value, ok, err := store.Get(after, StateScopeUser, "alice", "key"); err != nil || ok {
		t.Fatalf("read another environment's value: %v %v", value, err)
	}
}
