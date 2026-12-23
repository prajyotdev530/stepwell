package sw

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"

	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	"github.com/prajyotdev530/stepwell/gen/stepwell/v1/stepwellv1connect"
	"github.com/prajyotdev530/stepwell/internal/engine"
	"github.com/prajyotdev530/stepwell/internal/history"
	"github.com/prajyotdev530/stepwell/internal/server"
	"github.com/prajyotdev530/stepwell/internal/testdb"
)

type system struct {
	t      *testing.T
	pool   *pgxpool.Pool
	engine *engine.Engine
	client stepwellv1connect.StepwellServiceClient
}

func newSystem(t *testing.T, set engine.Settings) *system {
	t.Parallel()
	pool := testdb.New(t)
	e := engine.New(pool, set, slog.New(slog.DiscardHandler))
	ctx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { e.Run(ctx) })
	srv := httptest.NewServer(server.New(e, "secret"))
	t.Cleanup(func() { srv.Close(); stop(); wg.Wait() })
	return &system{t: t, pool: pool, engine: e, client: NewClient("secret", srv.URL)}
}

// worker starts a worker that stops with the test.
func (s *system) worker(id string, register func(*Worker)) {
	w := NewWorker(s.client, "q", id)
	register(w)
	ctx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { w.Run(ctx) })
	s.t.Cleanup(func() { stop(); wg.Wait() })
}

func (s *system) start(id, typ string, input any) {
	s.t.Helper()
	raw, _ := json.Marshal(input)
	if _, err := s.client.StartWorkflow(context.Background(), &pb.StartWorkflowRequest{WorkflowId: id, Type: typ, Queue: "q", Input: string(raw)}); err != nil {
		s.t.Fatal(err)
	}
}

func (s *system) wait(id string, what string, ok func(*pb.GetRunResponse) bool) *pb.GetRunResponse {
	s.t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		res, err := s.client.GetRun(context.Background(), &pb.GetRunRequest{WorkflowId: id})
		if err != nil {
			s.t.Fatal(err)
		}
		if ok(res) {
			return res
		}
	}
	s.t.Fatalf("%s: not %s in time", id, what)
	return nil
}

func (s *system) finish(id, status string) *pb.Run {
	s.t.Helper()
	run := s.wait(id, "closed", func(r *pb.GetRunResponse) bool { return r.Run.ClosedAt != nil }).Run
	if run.Status != status {
		s.t.Fatalf("%s is %s (%s), want %s", id, run.Status, run.Error, status)
	}
	return run
}

func (s *system) history(id string) []*pb.Event {
	s.t.Helper()
	res, err := s.client.GetHistory(context.Background(), &pb.GetHistoryRequest{WorkflowId: id})
	if err != nil {
		s.t.Fatal(err)
	}
	return res.Events
}

func (s *system) count(id, typ string) (n int) {
	for _, e := range s.history(id) {
		if e.Type == typ {
			n++
		}
	}
	return n
}

func (s *system) outcome(id string) history.Outcome {
	s.t.Helper()
	for _, e := range s.history(id) {
		if e.Type == history.StepCompleted || e.Type == history.StepFailed {
			var o history.Outcome
			if err := json.Unmarshal([]byte(e.Payload), &o); err != nil {
				s.t.Fatal(err)
			}
			return o
		}
	}
	s.t.Fatal("no step outcome")
	return history.Outcome{}
}

func one(opts ...StepOption) func(Context, int) (int, error) {
	return func(ctx Context, n int) (int, error) { return Execute[int](ctx, "step", n, opts...).Get() }
}

func TestTokenIsRequired(t *testing.T) {
	s := newSystem(t, engine.DefaultSettings())
	srv := httptest.NewServer(server.New(engine.New(s.pool, engine.DefaultSettings(), slog.Default()), "secret"))
	defer srv.Close()
	_, err := NewClient("wrong", srv.URL).ListRuns(context.Background(), &pb.ListRunsRequest{})
	if connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("got %v", err)
	}
}

// R4
func TestRetriesFollowThePolicy(t *testing.T) {
	s := newSystem(t, engine.DefaultSettings())
	var mu sync.Mutex
	var calls []time.Time
	keys := map[string]bool{}
	s.worker("w", func(w *Worker) {
		RegisterWorkflow(w, "retry", one(Retry(RetryPolicy{MaxAttempts: 4, Initial: 200 * time.Millisecond, Max: 400 * time.Millisecond})))
		RegisterStep(w, "step", func(ctx context.Context, _ int) (int, error) {
			mu.Lock()
			defer mu.Unlock()
			calls = append(calls, time.Now())
			keys[IdempotencyKey(ctx)] = true
			return 0, errors.New("not today")
		})
	})
	s.start("r", "retry", 1)
	s.finish("r", "failed")
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 4 || len(keys) != 1 {
		t.Fatalf("%d attempts with %d keys, want 4 with 1", len(calls), len(keys))
	}
	for i, want := range []time.Duration{200, 400, 400} {
		want *= time.Millisecond
		// Jitter takes off up to a fifth. A late start is allowed, an early one is not.
		if got := calls[i+1].Sub(calls[i]); got < want*8/10 || got > want+time.Second {
			t.Errorf("delay %d was %v, want about %v", i+1, got, want)
		}
	}
	if o := s.outcome("r"); o.Attempt != 4 || o.Error.Message != "not today" {
		t.Errorf("outcome %+v", o)
	}
}

// R4
func TestNonRetryableErrorsAreNotRetried(t *testing.T) {
	s := newSystem(t, engine.DefaultSettings())
	s.worker("w", func(w *Worker) {
		RegisterWorkflow(w, "final", one(RetryForever()))
		RegisterStep(w, "step", func(context.Context, int) (int, error) { return 0, NonRetryable(errors.New("no such account")) })
	})
	s.start("n", "final", 1)
	s.finish("n", "failed")
	if o := s.outcome("n"); o.Attempt != 1 || !o.Error.NonRetryable {
		t.Fatalf("outcome %+v", o)
	}
}

func claimStep(t *testing.T, s *system, worker string) *pb.StepClaim {
	t.Helper()
	for range 1000 {
		res, err := s.client.PollStepTask(context.Background(), &pb.PollStepTaskRequest{Queue: "q", WorkerId: worker, MaxTasks: 1})
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Tasks) == 1 {
			return &pb.StepClaim{RunId: res.Tasks[0].RunId, CommandId: res.Tasks[0].CommandId, WorkerId: worker, Attempt: res.Tasks[0].Attempt}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no step to claim")
	return nil
}

// R5 and R6: worker "slow" claims the step and goes quiet; "next" takes over; then slow reports.
func TestLateReportFromAnOldClaimIsRejected(t *testing.T) {
	set := engine.DefaultSettings()
	set.StepLease = 2 * time.Second
	s := newSystem(t, set)
	s.worker("flows", func(w *Worker) {
		w.MaxSteps = 0
		RegisterWorkflow(w, "one", one())
	})
	s.start("late", "one", 1)
	slow := claimStep(t, s, "slow")
	died := time.Now()
	next := claimStep(t, s, "next")
	if waited := time.Since(died); waited < time.Second || waited > 5*time.Second || next.Attempt != 2 {
		t.Fatalf("taken over after %v as attempt %d", waited, next.Attempt)
	}
	ctx := context.Background()
	before := len(s.history("late"))
	_, complete := s.client.CompleteStep(ctx, &pb.CompleteStepRequest{Claim: slow, Result: "666"})
	_, fail := s.client.FailStep(ctx, &pb.FailStepRequest{Claim: slow, Error: &pb.Error{Message: "late", NonRetryable: true}})
	_, beat := s.client.HeartbeatStep(ctx, &pb.HeartbeatStepRequest{Claim: slow})
	for _, err := range []error{complete, fail, beat} {
		if connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("late call answered %v", err)
		}
	}
	if after := len(s.history("late")); after != before {
		t.Fatalf("history grew from %d to %d", before, after)
	}
	// A repeat of a report whose reply was lost is answered with success.
	for range 2 {
		if _, err := s.client.CompleteStep(ctx, &pb.CompleteStepRequest{Claim: next, Result: "7"}); err != nil {
			t.Fatal(err)
		}
	}
	if run := s.finish("late", "completed"); run.Result != "7" || s.count("late", history.StepCompleted) != 1 {
		t.Fatalf("result %s", run.Result)
	}
	if o := s.outcome("late"); string(o.LastError) != `{"message": "lease expired on slow"}` {
		t.Errorf("last error %s", o.LastError)
	}
}

// R7: the first attempt ignores its deadline and hangs; heartbeats must not keep it alive.
func TestHungStepIsRetriedAtItsDeadline(t *testing.T) {
	set := engine.DefaultSettings()
	set.StepLease = 300 * time.Millisecond
	s := newSystem(t, set)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	var mu sync.Mutex
	var calls []time.Time
	s.worker("w", func(w *Worker) {
		RegisterWorkflow(w, "hang", one(Timeout(time.Second)))
		RegisterStep(w, "step", func(context.Context, int) (int, error) {
			mu.Lock()
			calls = append(calls, time.Now())
			first := len(calls) == 1
			mu.Unlock()
			if first {
				<-release
			}
			return 1, nil
		})
	})
	s.start("h", "hang", 1)
	s.finish("h", "completed")
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 2 {
		t.Fatalf("%d attempts", len(calls))
	}
	if gap := calls[1].Sub(calls[0]); gap < 900*time.Millisecond || gap > 3*time.Second {
		t.Fatalf("retried after %v, want about 1s", gap)
	}
}

func TestLongStepKeepsItsLease(t *testing.T) {
	set := engine.DefaultSettings()
	set.StepLease = 600 * time.Millisecond
	s := newSystem(t, set)
	register := func(w *Worker) {
		RegisterWorkflow(w, "long", one())
		RegisterStep(w, "step", func(context.Context, int) (int, error) { time.Sleep(2 * time.Second); return 1, nil })
	}
	s.worker("a", register)
	s.worker("b", register)
	s.start("l", "long", 1)
	s.finish("l", "completed")
	if o := s.outcome("l"); o.Attempt != 1 {
		t.Fatalf("took %d attempts", o.Attempt)
	}
}

func TestStepThatNeverReportsRunsOutOfAttempts(t *testing.T) {
	set := engine.DefaultSettings()
	set.StepLease = 200 * time.Millisecond
	s := newSystem(t, set)
	s.worker("flows", func(w *Worker) {
		w.MaxSteps = 0
		RegisterWorkflow(w, "crash", one(Retry(RetryPolicy{MaxAttempts: 2, Initial: time.Millisecond, Max: time.Millisecond})))
	})
	s.start("c", "crash", 1)
	claimStep(t, s, "x")
	claimStep(t, s, "x")
	s.finish("c", "failed")
	if n := s.count("c", history.StepFailed); n != 1 {
		t.Fatalf("%d StepFailed events", n)
	}
}

func TestPanickingWorkflowStaysOpenUntilFixed(t *testing.T) {
	s := newSystem(t, engine.DefaultSettings())
	var calls int
	s.worker("w", func(w *Worker) {
		w.MaxWorkflows = 1
		RegisterWorkflow(w, "p", func(Context, int) (int, error) {
			if calls++; calls == 1 {
				panic("bug")
			}
			return 3, nil
		})
	})
	s.start("p", "p", 1)
	s.wait("p", "failing", func(r *pb.GetRunResponse) bool { return r.Run.Error != "" && r.Run.ClosedAt == nil })
	s.finish("p", "completed")
}
