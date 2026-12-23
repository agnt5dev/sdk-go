package agnt5

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/agnt5dev/sdk-go/internal/pb/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// callShape lists, per call, the runs it carried and each run's write keys.
func callShape(client *writesEngineClient) []string {
	client.mu.Lock()
	defer client.mu.Unlock()
	var shape []string
	for _, request := range client.writes {
		var runs []string
		for _, run := range request.GetRuns() {
			var keys []string
			for _, write := range run.GetWrites() {
				keys = append(keys, write.GetBegin().GetStableKey())
			}
			runs = append(runs, run.GetRunId()+":"+strings.Join(keys, ","))
		}
		shape = append(shape, strings.Join(runs, " "))
	}
	return shape
}

// submitAll submits writes from goroutines and reports any that weren't
// WRITTEN.
type submitter struct {
	t       *testing.T
	batcher *activationWriteBatcher
	group   sync.WaitGroup
}

func (s *submitter) submit(runID string, write *pb.ActivationWrite) {
	s.group.Add(1)
	go func() {
		defer s.group.Done()
		result, err := s.batcher.submit(context.Background(), testWriteTarget(runID), write)
		if err != nil || result.GetOutcome() != pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_WRITTEN {
			s.t.Errorf("%s/%s: %v, %v", runID, write.GetBegin().GetStableKey(), result, err)
		}
	}()
}

// queueBehindAGatedCall opens one call and holds it, so what is submitted
// next queues.
func queueBehindAGatedCall(t *testing.T, client *writesEngineClient, s *submitter) {
	t.Helper()
	s.submit("run-0", testStepWrite("first"))
	waitForWrites(t, func() bool { writes, _, _ := client.counts(); return writes == 1 })
}

func TestActivationWriteBatcherCapsACallAt256Writes(t *testing.T) {
	client := &writesEngineClient{gate: make(chan struct{})}
	s := &submitter{t: t, batcher: &activationWriteBatcher{client: client, maxCalls: 1}}
	queueBehindAGatedCall(t, client, s)
	for index := range 300 {
		s.submit(fmt.Sprintf("run-%d", index+1), testStepWrite("k"))
	}
	waitForWrites(t, func() bool { return queuedWriteCount(s.batcher) == 300 })
	close(client.gate)
	s.group.Wait()
	var sizes []int
	for _, request := range client.writes {
		sizes = append(sizes, len(request.GetRuns()))
	}
	if fmt.Sprint(sizes) != "[1 256 44]" {
		t.Fatalf("writes per call = %v, want [1 256 44]", sizes)
	}
}

func TestActivationWriteBatcherCapsACallAt1MiB(t *testing.T) {
	client := &writesEngineClient{gate: make(chan struct{})}
	s := &submitter{t: t, batcher: &activationWriteBatcher{client: client, maxCalls: 1}}
	queueBehindAGatedCall(t, client, s)
	sized := func(key string, bytes int) *pb.ActivationWrite {
		write := testStepWrite(key)
		write.Outcome = &pb.ActivationWrite_Completed{Completed: &pb.CompleteActivationRequest{Output: inlineActivationPayload(make([]byte, bytes))}}
		return write
	}
	for index, write := range []*pb.ActivationWrite{
		sized("a", 400<<10),
		sized("b", 400<<10),
		sized("c", 400<<10),
		sized("big", 1536<<10),
		sized("e", 10),
	} {
		s.submit("run-"+write.GetBegin().GetStableKey(), write)
		waitForWrites(t, func() bool { return queuedWriteCount(s.batcher) == index+1 })
	}
	close(client.gate)
	s.group.Wait()
	want := []string{"run-0:first", "run-a:a run-b:b", "run-c:c", "run-big:big", "run-e:e"}
	if got := callShape(client); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("calls = %q, want %q: 1 MiB a call, and a bigger write alone", got, want)
	}
}

// A call the runtime refuses as too big wrote nothing: it goes again in
// halves, each run's writes in order, and every write is decided.
func TestActivationWriteBatcherSplitsACallTheRuntimeFindsTooBig(t *testing.T) {
	client := &writesEngineClient{gate: make(chan struct{})}
	client.answer = func(_ int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		total := 0
		for _, run := range request.GetRuns() {
			total += len(run.GetWrites())
		}
		if total > 2 {
			return nil, status.Error(codes.ResourceExhausted, "message larger than max")
		}
		return writtenResponse(request, pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED), nil
	}
	s := &submitter{t: t, batcher: &activationWriteBatcher{client: client, maxCalls: 1}}
	queueBehindAGatedCall(t, client, s)
	for index, write := range []struct{ run, key string }{{"run-1", "a"}, {"run-1", "b"}, {"run-1", "c"}, {"run-2", "d"}} {
		s.submit(write.run, testStepWrite(write.key))
		waitForWrites(t, func() bool { return queuedWriteCount(s.batcher) == index+1 })
	}
	close(client.gate)
	s.group.Wait()
	want := []string{"run-0:first", "run-1:a,b,c run-2:d", "run-1:a,b,c", "run-1:a", "run-1:b,c", "run-2:d"}
	if got := callShape(client); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("calls = %q, want %q", got, want)
	}
}

// A single write too big for the runtime is an error, not sent again.
func TestActivationWriteBatcherDoesNotResendASingleWriteTooBig(t *testing.T) {
	client := &writesEngineClient{answer: func(int, *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		return nil, status.Error(codes.OutOfRange, "message larger than max")
	}}
	batcher := &activationWriteBatcher{client: client}
	if _, err := batcher.submit(context.Background(), testWriteTarget("run-1"), testStepWrite("a")); err == nil {
		t.Fatal("want an error for a write the runtime can never take")
	}
	if writes, _, _ := client.counts(); writes != 1 {
		t.Fatalf("calls = %d, want 1", writes)
	}
}

// A run whose call is stuck on a slow partition owner doesn't hold up
// another run's write.
func TestActivationWriteBatcherKeepsAStalledRunFromBlockingAnother(t *testing.T) {
	stall := make(chan struct{})
	client := &writesEngineClient{answer: func(_ int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		if request.GetRuns()[0].GetRunId() == "run-1" {
			<-stall
		}
		return writtenResponse(request, pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED), nil
	}}
	batcher := &activationWriteBatcher{client: client}
	stalled := make(chan error, 1)
	go func() {
		_, err := batcher.submit(context.Background(), testWriteTarget("run-1"), testStepWrite("a"))
		stalled <- err
	}()
	waitForWrites(t, func() bool { writes, _, _ := client.counts(); return writes == 1 })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := batcher.submit(ctx, testWriteTarget("run-2"), testStepWrite("b"))
	if err != nil || result.GetOutcome() != pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_WRITTEN {
		t.Fatalf("run-2 behind a stalled run-1: %v, %v", result, err)
	}
	close(stall)
	if err := <-stalled; err != nil {
		t.Fatalf("run-1: %v", err)
	}
}

// A write that goes again goes ahead of the run's writes made after it.
func TestActivationWriteBatcherResendsAheadOfTheRunsLaterWrites(t *testing.T) {
	client := &writesEngineClient{gate: make(chan struct{})}
	client.answer = func(call int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		if call == 0 {
			return answerWrites(func(int, *pb.RunActivationWrites, *pb.ActivationWrite) *pb.ActivationWriteResult {
				return &pb.ActivationWriteResult{Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_RETRY}
			})(call, request)
		}
		return writtenResponse(request, pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED), nil
	}
	s := &submitter{t: t, batcher: &activationWriteBatcher{client: client, resendDelay: func(int) time.Duration { return time.Millisecond }}}
	s.submit("run-1", testStepWrite("a"))
	waitForWrites(t, func() bool { writes, _, _ := client.counts(); return writes == 1 })
	s.submit("run-1", testStepWrite("b"))
	waitForWrites(t, func() bool { return queuedWriteCount(s.batcher) == 1 })
	close(client.gate)
	s.group.Wait()
	want := []string{"run-1:a", "run-1:a,b"}
	if got := callShape(client); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("calls = %q, want %q", got, want)
	}
}

func TestActivationWriteResendDelayHasJitter(t *testing.T) {
	seen := map[time.Duration]bool{}
	for range 200 {
		delay := activationWriteResendDelay(3)
		if delay < 150*time.Millisecond || delay >= 450*time.Millisecond {
			t.Fatalf("delay = %v, want within half and one and a half of 300ms", delay)
		}
		seen[delay] = true
	}
	if len(seen) < 2 {
		t.Fatal("resend delays don't vary")
	}
}

// Step writes turn off for the worker with one warning that names the
// worker session, the trigger, the runtime's message and the run, and keep
// the reason. A new session that offers them again turns them back on.
func TestStepWritesTurnOffOnceAndComeBackOnANewSession(t *testing.T) {
	warnings := captureActivationWritesLog(t)
	client := &writesEngineClient{gate: make(chan struct{})}
	client.answer = answerWrites(func(int, *pb.RunActivationWrites, *pb.ActivationWrite) *pb.ActivationWriteResult {
		return &pb.ActivationWriteResult{Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_UNSUPPORTED, Message: "owner predates step writes"}
	})
	writer := newFastWriter(client)
	writer.writes.maxCalls = 1
	var group sync.WaitGroup
	for _, runID := range []string{"run-1", "run-2"} {
		group.Add(1)
		go func() {
			defer group.Done()
			if _, err := writer.writes.submit(context.Background(), testWriteTarget(runID), testStepWrite("a")); err == nil {
				t.Errorf("%s: want unsupported", runID)
			}
		}()
		waitForWrites(t, func() bool {
			writes, _, _ := client.counts()
			return writes == 1 && (runID == "run-1" || queuedWriteCount(writer.writes) == 1)
		})
	}
	close(client.gate)
	group.Wait()
	if writes, _, _ := client.counts(); writes != 2 {
		t.Fatalf("calls = %d, want both runs answered UNSUPPORTED", writes)
	}
	got := warnings()
	if strings.Count(got, "[WARN]") != 1 || !strings.Contains(got, "worker session session-1") || !strings.Contains(got, "UNSUPPORTED") ||
		!strings.Contains(got, "run run-1") || !strings.Contains(got, "owner predates step writes") {
		t.Fatalf("warnings = %q, want one naming the session, trigger, run and message", got)
	}
	if reason := writer.writes.whyOff(); !strings.Contains(reason, "UNSUPPORTED for run run-1: owner predates step writes") {
		t.Fatalf("reason = %q", reason)
	}

	worker := NewWorker("svc", WithDurableActivationArtifact("0lJSBAIElTtKmSY0S/XeONW7020B5x6yW0xopTX5kkg="))
	worker.checkpointWriter = writer
	if err := worker.applyProtocolNegotiation([]string{durableActivationV1Capability}, nil); err != nil {
		t.Fatal(err)
	}
	if writer.activationWritesAvailable() {
		t.Fatal("a session without the capability leaves step writes off")
	}
	if err := worker.applyProtocolNegotiation([]string{durableActivationV1Capability, activationWritesV1Capability}, nil); err != nil {
		t.Fatal(err)
	}
	if !writer.activationWritesAvailable() || writer.writes.whyOff() != "" {
		t.Fatalf("a session offering step writes turns them back on; reason %q", writer.writes.whyOff())
	}
}

// A run's writes the runtime found too big go again in halves, the second
// only once the first was taken: past a write it didn't take, the runtime
// would not have tried the rest, so they wait their turn.
func TestActivationWriteBatcherSendsASecondHalfOnlyAfterTheFirstIsTaken(t *testing.T) {
	var retried atomic.Bool
	client := &writesEngineClient{gate: make(chan struct{})}
	client.answer = func(call int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		writes := 0
		for _, run := range request.GetRuns() {
			writes += len(run.GetWrites())
		}
		if writes > 1 {
			return nil, status.Error(codes.ResourceExhausted, "message too big")
		}
		if request.GetRuns()[0].GetWrites()[0].GetBegin().GetStableKey() == "a" && retried.CompareAndSwap(false, true) {
			return answerWrites(func(int, *pb.RunActivationWrites, *pb.ActivationWrite) *pb.ActivationWriteResult {
				return &pb.ActivationWriteResult{Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_RETRY}
			})(call, request)
		}
		return writtenResponse(request, pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED), nil
	}
	batcher := &activationWriteBatcher{client: client, maxCalls: 1, resendDelay: func(int) time.Duration { return time.Millisecond }}
	s := &submitter{t: t, batcher: batcher}
	queueBehindAGatedCall(t, client, s)
	s.submit("run-1", testStepWrite("a"))
	waitForWrites(t, func() bool { return queuedWriteCount(batcher) == 1 })
	s.submit("run-1", testStepWrite("b"))
	waitForWrites(t, func() bool { return queuedWriteCount(batcher) == 2 })
	close(client.gate)
	s.group.Wait()
	// "a" alone answers RETRY, so "b" goes with it again, never ahead of it.
	want := []string{"run-0:first", "run-1:a,b", "run-1:a", "run-1:a,b", "run-1:a", "run-1:b"}
	if got := callShape(client); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("calls = %q, want %q", got, want)
	}
}

// A call refused as too big decided nothing, so it doesn't spend the sends of
// the writes it carried: each still gets twenty calls that the runtime tried.
func TestActivationWriteBatcherDoesNotCountACallRefusedAsTooBig(t *testing.T) {
	client := &writesEngineClient{gate: make(chan struct{})}
	client.answer = func(call int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		if call == 0 {
			return writtenResponse(request, pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED), nil
		}
		if len(request.GetRuns()[0].GetWrites()) > 1 {
			return nil, status.Error(codes.ResourceExhausted, "message too big")
		}
		return answerWrites(func(int, *pb.RunActivationWrites, *pb.ActivationWrite) *pb.ActivationWriteResult {
			return &pb.ActivationWriteResult{Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_RETRY, Message: "no leader"}
		})(call, request)
	}
	batcher := &activationWriteBatcher{client: client, maxCalls: 1, resendDelay: func(int) time.Duration { return time.Millisecond }}
	s := &submitter{t: t, batcher: batcher}
	queueBehindAGatedCall(t, client, s)
	errs := make(map[string]chan error)
	for i, key := range []string{"a", "b"} {
		errs[key] = make(chan error, 1)
		go func() {
			_, err := batcher.submit(context.Background(), testWriteTarget("run-1"), testStepWrite(key))
			errs[key] <- err
		}()
		waitForWrites(t, func() bool { return queuedWriteCount(batcher) == i+1 })
	}
	close(client.gate)
	s.group.Wait()
	for _, key := range []string{"a", "b"} {
		err := <-errs[key]
		var activationErr *ActivationError
		if !errors.As(err, &activationErr) || activationErr.Code != ActivationErrorUnknownOutcome || !strings.Contains(err.Error(), "after 20 sends") {
			t.Fatalf("%s: err = %v, want UNKNOWN_OUTCOME after 20 sends", key, err)
		}
	}
	tried := map[string]int{}
	refused := 0
	for _, shape := range callShape(client)[1:] {
		if strings.Contains(shape, ",") {
			refused++
			continue
		}
		tried[shape]++
	}
	if refused == 0 || tried["run-1:a"] != 20 || tried["run-1:b"] != 20 {
		t.Fatalf("refused calls %d, tried %v; want each write tried 20 times besides the refused calls", refused, tried)
	}
}

// A write whose step stopped waiting for it before it went is dropped, not
// sent, and the run behind it is sent as if it had never been queued.
func TestActivationWriteBatcherDropsAWriteNoOneWaitsFor(t *testing.T) {
	client := &writesEngineClient{gate: make(chan struct{})}
	batcher := &activationWriteBatcher{client: client, maxCalls: 1}
	s := &submitter{t: t, batcher: batcher}
	queueBehindAGatedCall(t, client, s)
	ctx, cancel := context.WithCancel(context.Background())
	gone := make(chan error, 1)
	go func() {
		_, err := batcher.submit(ctx, testWriteTarget("run-1"), testStepWrite("gone"))
		gone <- err
	}()
	waitForWrites(t, func() bool { return queuedWriteCount(batcher) == 1 })
	cancel()
	if err := <-gone; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled write: %v", err)
	}
	s.submit("run-1", testStepWrite("kept"))
	waitForWrites(t, func() bool { return queuedWriteCount(batcher) == 2 })
	close(client.gate)
	s.group.Wait()
	if got, want := callShape(client), []string{"run-0:first", "run-1:kept"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("calls = %q, want %q", got, want)
	}
	waitForWrites(t, func() bool {
		batcher.mu.Lock()
		defer batcher.mu.Unlock()
		return len(batcher.runs) == 0 && len(batcher.ready) == 0 && batcher.calls == 0
	})
}

// A worker has at most eight calls open; a ninth run's write waits for one
// of them to end.
func TestActivationWriteBatcherOpensAtMostEightCalls(t *testing.T) {
	release := make(chan struct{})
	client := &writesEngineClient{answer: func(_ int, request *pb.WriteActivationsRequest) (*pb.WriteActivationsResponse, error) {
		<-release
		return writtenResponse(request, pb.ActivationStatus_ACTIVATION_STATUS_COMPLETED), nil
	}}
	batcher := &activationWriteBatcher{client: client}
	s := &submitter{t: t, batcher: batcher}
	for i := range 9 {
		s.submit(fmt.Sprintf("run-%d", i), testStepWrite("a"))
		if i < 8 {
			waitForWrites(t, func() bool { writes, _, _ := client.counts(); return writes == i+1 })
		}
	}
	waitForWrites(t, func() bool { writes, _, _ := client.counts(); return queuedWriteCount(batcher) == 1 || writes == 9 })
	if writes, _, _ := client.counts(); writes != 8 {
		t.Fatalf("calls open = %d, want 8 with the ninth run's write queued", writes)
	}
	close(release)
	s.group.Wait()
	if writes, _, _ := client.counts(); writes != 9 {
		t.Fatalf("calls = %d, want the ninth sent once a call ended", writes)
	}
}

// NOT_ATTEMPTED says the runtime didn't try the write, so it can't have
// landed; RETRY says it may have.
func TestActivationWriteNotAttemptedCannotHaveLanded(t *testing.T) {
	for outcome, mayHaveLanded := range map[pb.ActivationWriteOutcome]bool{
		pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_NOT_ATTEMPTED: false,
		pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_RETRY:         true,
	} {
		t.Run(outcome.String(), func(t *testing.T) {
			captureActivationWritesLog(t)
			client := &writesEngineClient{answer: answerWrites(func(call int, _ *pb.RunActivationWrites, _ *pb.ActivationWrite) *pb.ActivationWriteResult {
				if call == 0 {
					return &pb.ActivationWriteResult{Outcome: outcome}
				}
				return &pb.ActivationWriteResult{Outcome: pb.ActivationWriteOutcome_ACTIVATION_WRITE_OUTCOME_UNSUPPORTED}
			})}
			batcher := &activationWriteBatcher{client: client, resendDelay: func(int) time.Duration { return time.Millisecond }}
			_, err := batcher.submit(context.Background(), testWriteTarget("run-1"), testStepWrite("a"))
			var unsupported *stepWritesUnsupportedError
			if !errors.As(err, &unsupported) || unsupported.mayHaveLanded != mayHaveLanded {
				t.Fatalf("err = %#v, want unsupported with mayHaveLanded %v", err, mayHaveLanded)
			}
		})
	}
}
