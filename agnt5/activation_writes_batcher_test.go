package agnt5

import (
	"context"
	"fmt"
	"strings"
	"sync"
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
// trigger, the runtime's message and the run, and keep the reason. A new
// session that offers them again turns them back on.
func TestStepWritesTurnOffOnceAndComeBackOnANewSession(t *testing.T) {
	warnings := captureActivationWritesWarnings(t)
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
	if strings.Count(got, "[WARN]") != 1 || !strings.Contains(got, "UNSUPPORTED") || !strings.Contains(got, "run run-1") || !strings.Contains(got, "owner predates step writes") {
		t.Fatalf("warnings = %q, want one naming the trigger, run and message", got)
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
