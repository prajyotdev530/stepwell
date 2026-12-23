package sw

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	"github.com/prajyotdev530/stepwell/internal/engine"
	"github.com/prajyotdev530/stepwell/internal/history"
	"github.com/prajyotdev530/stepwell/internal/testdb"
)

func (s *system) signal(id, signalID, payload string) error {
	_, err := s.client.SignalWorkflow(context.Background(), &pb.SignalWorkflowRequest{WorkflowId: id, Name: "go", SignalId: signalID, Payload: payload})
	return err
}

func (s *system) at(id, typ string) time.Time {
	s.t.Helper()
	for _, e := range s.history(id) {
		if e.Type == typ {
			return e.CreatedAt.AsTime()
		}
	}
	s.t.Fatalf("no %s in %s", typ, id)
	return time.Time{}
}

// R8: no engine is running when the timer comes due.
func TestTimerFiresAfterEverythingWasDown(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	p := newProcess(t, pool, "w")
	p.flows["nap"] = wrapWorkflow(func(ctx Context, _ int) (int, error) { return 1, Sleep(ctx, 300*time.Millisecond) })
	start(t, p, "nap", "nap", 0)
	p.work("nap")
	time.Sleep(500 * time.Millisecond)

	e := engine.New(pool, quick, slog.New(slog.DiscardHandler))
	ctx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { e.Run(ctx) })
	defer func() { stop(); wg.Wait() }()
	if run := p.until("nap", "nap", closed); run.Status != "completed" {
		t.Fatalf("%s %s", run.Status, run.Error)
	}
}

func TestTimersNeverFireEarlyOrTwice(t *testing.T) {
	s := newSystem(t, engine.DefaultSettings())
	second := engine.New(s.pool, engine.DefaultSettings(), slog.New(slog.DiscardHandler))
	ctx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { second.Run(ctx) })
	defer func() { stop(); wg.Wait() }()
	s.worker("w", func(w *Worker) {
		RegisterWorkflow(w, "nap", func(ctx Context, _ int) (int, error) { return 1, Sleep(ctx, 400*time.Millisecond) })
	})
	ids := []string{"a", "b", "c", "d", "e", "f"}
	for _, id := range ids {
		s.start(id, "nap", 0)
	}
	for _, id := range ids {
		s.finish(id, "completed")
		if slept := s.at(id, history.TimerFired).Sub(s.at(id, history.TimerStarted)); slept < 400*time.Millisecond {
			t.Errorf("%s fired after %v", id, slept)
		}
		if n := s.count(id, history.TimerFired); n != 1 {
			t.Errorf("%s fired %d times", id, n)
		}
	}
}

// R9
func TestSameSignalFiveTimesCountsOnce(t *testing.T) {
	s := newSystem(t, engine.DefaultSettings())
	s.worker("w", func(w *Worker) {
		RegisterWorkflow(w, "wait", func(ctx Context, _ int) ([]bool, error) {
			_, first, err := WaitSignal[int](ctx, "go", time.Hour)
			if err != nil {
				return nil, err
			}
			_, second, err := WaitSignal[int](ctx, "go", 300*time.Millisecond)
			return []bool{first, second}, err
		})
	})
	s.start("s", "wait", 0)
	for range 5 {
		if err := s.signal("s", "approval-1", "1"); err != nil {
			t.Fatal(err)
		}
	}
	if run := s.finish("s", "completed"); run.Result != "[true, false]" || s.count("s", history.SignalReceived) != 1 {
		t.Fatalf("result %s", run.Result)
	}
	if err := s.signal("s", "approval-1", "1"); err != nil {
		t.Errorf("repeat after closing: %v", err)
	}
	if err := s.signal("s", "approval-2", "1"); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("new signal after closing: %v", err)
	}
}

// A signal that lands while the workflow is deciding to finish must not be lost.
func TestFinishIsRefusedWhileASignalIsUnseen(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	p := newProcess(t, pool, "w")
	start(t, p, "f", "x", 0)
	task, _ := p.claimWorkflow()
	ctx := context.Background()
	if err := p.e.SignalWorkflow(ctx, "f", "go", "1", []byte(`1`)); err != nil {
		t.Fatal(err)
	}
	finish := engine.Completion{RunID: task.RunID, WorkerID: "w", Claim: task.Claim, SeenSeq: 1, Close: &pb.CloseRun{Status: "completed", Result: "1"}}
	if accepted, err := p.e.CompleteWorkflowTask(ctx, finish); err != nil || accepted {
		t.Fatalf("accepted %v, error %v", accepted, err)
	}
	task, ok := p.claimWorkflow()
	if !ok || len(task.Events) != 2 {
		t.Fatalf("not replayed at once: %v with %d events", ok, len(task.Events))
	}
	finish.Claim, finish.SeenSeq = task.Claim, 2
	if accepted, err := p.e.CompleteWorkflowTask(ctx, finish); err != nil || !accepted {
		t.Fatalf("accepted %v, error %v", accepted, err)
	}
}

func sagaFlow(ctx Context, _ int) (int, error) {
	saga := NewSaga(ctx)
	for _, name := range []string{"one", "two"} {
		saga.Undo("undo", name)
		if _, err := Execute[int](ctx, "do", name).Get(); err != nil {
			return 0, saga.Rollback(err)
		}
	}
	if _, err := Execute[int](ctx, "do", "bad").Get(); err != nil {
		return 0, saga.Rollback(err)
	}
	return 1, nil
}

// R11: the worker running the first undo dies; the undo still happens, in reverse order.
func TestUndoRunsInReverseAndSurvivesACrash(t *testing.T) {
	set := engine.DefaultSettings()
	set.StepLease = 500 * time.Millisecond
	s := newSystem(t, set)
	s.worker("flows", func(w *Worker) { w.MaxSteps = 0; RegisterWorkflow(w, "saga", sagaFlow) })
	s.start("s", "saga", 0)
	ctx := context.Background()
	for range 2 {
		if _, err := s.client.CompleteStep(ctx, &pb.CompleteStepRequest{Claim: claimStep(t, s, "x"), Result: "1"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.client.FailStep(ctx, &pb.FailStepRequest{Claim: claimStep(t, s, "x"), Error: &pb.Error{Message: "bad", NonRetryable: true}}); err != nil {
		t.Fatal(err)
	}
	claimStep(t, s, "dies-during-undo")

	var mu sync.Mutex
	var undone []string
	s.worker("next", func(w *Worker) {
		w.MaxWorkflows = 0
		RegisterStep(w, "undo", func(_ context.Context, what string) (Empty, error) {
			mu.Lock()
			defer mu.Unlock()
			undone = append(undone, what)
			return Empty{}, nil
		})
	})
	run := s.finish("s", "failed")
	mu.Lock()
	defer mu.Unlock()
	if len(undone) != 2 || undone[0] != "two" || undone[1] != "one" || run.Error != "step do failed after 1 attempt(s): bad" {
		t.Fatalf("undone %v, error %q", undone, run.Error)
	}
}

func TestCancelWakesAWaitingWorkflow(t *testing.T) {
	s := newSystem(t, engine.DefaultSettings())
	s.worker("w", func(w *Worker) {
		RegisterWorkflow(w, "wait", func(ctx Context, _ int) (int, error) {
			_, _, err := WaitSignal[int](ctx, "go", 0)
			if !errors.Is(err, ErrCancelled) {
				return 0, errors.New("not cancelled")
			}
			_, err2 := Execute[int](WithoutCancel(ctx), "clean", 1).Get()
			return 0, errors.Join(err, err2)
		})
		RegisterStep(w, "clean", func(_ context.Context, n int) (int, error) { return n, nil })
	})
	s.start("c", "wait", 0)
	for range 2 {
		if _, err := s.client.CancelWorkflow(context.Background(), &pb.CancelWorkflowRequest{WorkflowId: "c"}); err != nil {
			t.Fatal(err)
		}
	}
	s.finish("c", "cancelled")
	if s.count("c", history.CancelRequested) != 1 || s.count("c", history.StepCompleted) != 1 {
		t.Fatal("cancel or cleanup missing")
	}
}
