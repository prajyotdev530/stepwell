package sw

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prajyotdev530/stepwell/internal/engine"
	"github.com/prajyotdev530/stepwell/internal/history"
	"github.com/prajyotdev530/stepwell/internal/store"
	"github.com/prajyotdev530/stepwell/internal/testdb"
)

var quick = engine.Settings{StepLease: 200 * time.Millisecond, WorkflowLease: 200 * time.Millisecond, BlockedRetry: 100 * time.Millisecond}

// process is an engine and a worker in one, driven one task at a time so that a test can
// stop it at any point.
type process struct {
	t     *testing.T
	e     *engine.Engine
	name  string
	flows map[string]workflowFunc
	steps map[string]stepFunc
	runs  map[string]int // how often each step's code ran
}

func newProcess(t *testing.T, pool *pgxpool.Pool, name string) *process {
	return &process{t: t, e: engine.New(pool, quick, slog.New(slog.DiscardHandler)), name: name,
		flows: map[string]workflowFunc{}, steps: map[string]stepFunc{}, runs: map[string]int{}}
}

func (p *process) claimWorkflow() (engine.WorkflowTask, bool) {
	tasks, err := p.e.PollWorkflowTasks(context.Background(), "q", p.name, 1)
	if err != nil {
		p.t.Fatal(err)
	}
	if len(tasks) == 0 {
		return engine.WorkflowTask{}, false
	}
	return tasks[0], true
}

func (p *process) work(typ string) bool {
	ctx := context.Background()
	if task, ok := p.claimWorkflow(); ok {
		d := runReplay(task.RunID.String(), p.flows[typ], toEvents(task.Events))
		var err error
		if cause := cmpError(d); cause != nil {
			err = p.e.FailWorkflowTask(ctx, task.RunID, p.name, task.Claim, stepFailure(cause), d.mismatch != nil)
		} else {
			_, err = p.e.CompleteWorkflowTask(ctx, engine.Completion{RunID: task.RunID, WorkerID: p.name, Claim: task.Claim,
				SeenSeq: task.Events[len(task.Events)-1].Seq, Commands: d.commands, Close: d.close})
		}
		if err != nil {
			p.t.Fatal(err)
		}
		return true
	}
	tasks, err := p.e.PollStepTasks(ctx, "q", p.name, 1)
	if err != nil {
		p.t.Fatal(err)
	}
	for _, s := range tasks {
		p.runs[s.Name]++
		out, err := p.steps[s.Name](withKey(ctx, s.RunID.String(), s.CommandID), s.Input)
		if err != nil {
			p.t.Fatal(err)
		}
		if err := p.e.CompleteStep(ctx, engine.StepClaim{RunID: s.RunID, CommandID: s.CommandID, WorkerID: p.name, Attempt: s.Attempt}, out); err != nil {
			p.t.Fatal(err)
		}
	}
	return len(tasks) > 0
}

func cmpError(d decision) error {
	if d.mismatch != nil {
		return d.mismatch
	}
	return d.failure
}

func (p *process) until(typ, workflowID string, done func(store.Run) bool) store.Run {
	p.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		run, err := p.e.GetRun(context.Background(), workflowID)
		if err != nil {
			p.t.Fatal(err)
		}
		if done(run) {
			return run
		}
		if !p.work(typ) {
			time.Sleep(5 * time.Millisecond)
		}
	}
	p.t.Fatal("workflow did not get there in time")
	return store.Run{}
}

func closed(r store.Run) bool { return r.ClosedAt.Valid }

func threeSteps(ctx Context, n int) (int, error) {
	a, b := Execute[int](ctx, "add", n), Execute[int](ctx, "add", n+1)
	x, err := a.Get()
	if err != nil {
		return 0, err
	}
	y, err := b.Get()
	if err != nil {
		return 0, err
	}
	return Execute[int](ctx, "double", x+y).Get()
}

func threeStepProcess(t *testing.T, pool *pgxpool.Pool, name string) *process {
	p := newProcess(t, pool, name)
	p.flows["three"] = wrapWorkflow(threeSteps)
	p.steps["add"] = wrapStep(func(_ context.Context, n int) (int, error) { return n + 1, nil })
	p.steps["double"] = wrapStep(func(_ context.Context, n int) (int, error) { return n * 2, nil })
	return p
}

func start(t *testing.T, p *process, id, typ string, input any) store.Run {
	t.Helper()
	raw, _ := json.Marshal(input)
	run, err := p.e.StartWorkflow(context.Background(), id, typ, "q", raw)
	if err != nil {
		t.Fatal(err)
	}
	return run
}

// R1
func TestStartingTwiceReturnsTheSameRun(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	p := newProcess(t, pool, "w")
	ids := make([]string, 100)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Go(func() {
			run, err := p.e.StartWorkflow(context.Background(), "same", "three", "q", json.RawMessage(`1`))
			if err != nil {
				t.Error(err)
			}
			ids[i] = run.ID.String()
		})
	}
	wg.Wait()
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("two runs: %s and %s", ids[0], id)
		}
	}
	var runs, events, tasks int
	if err := pool.QueryRow(context.Background(), `SELECT (SELECT count(*) FROM runs), (SELECT count(*) FROM events), (SELECT count(*) FROM workflow_tasks)`).Scan(&runs, &events, &tasks); err != nil {
		t.Fatal(err)
	}
	if runs != 1 || events != 1 || tasks != 1 {
		t.Fatalf("runs %d events %d tasks %d", runs, events, tasks)
	}
}

// R2: worker a dies holding a claim once history has k events; worker b carries on.
func TestKillAfterEachEvent(t *testing.T) {
	t.Parallel()
	const events = 9 // start, 3 scheduled, 3 completed, closed, and one more to run past the end
	for k := int64(1); k <= events; k++ {
		t.Run(fmt.Sprint(k), func(t *testing.T) {
			t.Parallel()
			pool := testdb.New(t)
			a, b := threeStepProcess(t, pool, "a"), threeStepProcess(t, pool, "b")
			id := fmt.Sprintf("kill-%d", k)
			start(t, a, id, "three", 1)
			a.until("three", id, func(r store.Run) bool { return r.LastSeq >= k || closed(r) })
			if _, ok := a.claimWorkflow(); !ok {
				if _, err := a.e.PollStepTasks(context.Background(), "q", "a", 1); err != nil {
					t.Fatal(err)
				}
			}
			run := b.until("three", id, closed)
			if run.Status != "completed" || string(run.Result) != "10" {
				t.Fatalf("%s %s %s", run.Status, run.Result, run.Error)
			}
			if a.runs["add"]+b.runs["add"] != 2 || a.runs["double"]+b.runs["double"] != 1 {
				t.Fatalf("finished steps ran again: a %v b %v", a.runs, b.runs)
			}
			checkHistory(t, a.e, run)
		})
	}
}

func checkHistory(t *testing.T, e *engine.Engine, run store.Run) {
	t.Helper()
	rows, err := e.GetHistory(context.Background(), run.ID)
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range rows {
		if r.Seq != int64(i+1) {
			t.Fatalf("event %d has number %d", i+1, r.Seq)
		}
	}
	if int64(len(rows)) != run.LastSeq || rows[len(rows)-1].Type != history.WorkflowCompleted {
		t.Fatalf("history has %d events, last_seq is %d", len(rows), run.LastSeq)
	}
}

// R12
func TestSwappedStepsBlockTheRunUntilRestored(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	order := func(first, second string) workflowFunc {
		return wrapWorkflow(func(ctx Context, n int) (int, error) {
			a, err := Execute[int](ctx, first, n).Get()
			if err != nil {
				return 0, err
			}
			return Execute[int](ctx, second, a).Get()
		})
	}
	p := threeStepProcess(t, pool, "w")
	p.flows["two"] = order("add", "double")
	start(t, p, "swap", "two", 1)
	p.until("two", "swap", func(r store.Run) bool { return r.LastSeq >= 2 })

	p.flows["two"] = order("double", "add")
	run := p.until("two", "swap", func(r store.Run) bool { return r.Status == "blocked" })
	if len(run.Error) == 0 || closed(run) {
		t.Fatalf("blocked run has error %s", run.Error)
	}

	p.flows["two"] = order("add", "double")
	run = p.until("two", "swap", closed)
	if run.Status != "completed" || string(run.Result) != "4" || run.Error != nil {
		t.Fatalf("%s %s %s", run.Status, run.Result, run.Error)
	}
}
