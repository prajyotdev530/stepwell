package sw

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"connectrpc.com/connect"

	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	"github.com/prajyotdev530/stepwell/gen/stepwell/v1/stepwellv1connect"
)

const (
	pollInterval = 100 * time.Millisecond
	reportFor    = time.Minute // how long to keep retrying a report nobody has answered
	// Docker and systemd kill a process some seconds after asking it to stop, 10 for Docker.
	shutdownGrace = 7 * time.Second
)

var (
	errClaimLost = errors.New("claim lost")
	errShutdown  = errors.New("worker is shutting down")
)

// Worker runs workflows and steps from one queue. It talks only to the server.
type Worker struct {
	client stepwellv1connect.StepwellServiceClient
	queue  string
	id     string
	flows  map[string]workflowFunc
	steps  map[string]stepFunc
	grace  time.Duration

	// MaxSteps and MaxWorkflows limit how many tasks run at once.
	MaxSteps, MaxWorkflows int
}

// NewWorker creates a worker. Its ID must be different from every other live worker's.
func NewWorker(client stepwellv1connect.StepwellServiceClient, queue, id string) *Worker {
	return &Worker{client: client, queue: queue, id: id, grace: shutdownGrace, MaxSteps: 10, MaxWorkflows: 4,
		flows: map[string]workflowFunc{}, steps: map[string]stepFunc{}}
}

func RegisterWorkflow[I, O any](w *Worker, name string, fn func(Context, I) (O, error)) {
	w.flows[name] = wrapWorkflow(fn)
}

func RegisterStep[I, O any](w *Worker, name string, fn func(context.Context, I) (O, error)) {
	w.steps[name] = wrapStep(fn)
}

// Run works until ctx is done. It then finishes the tasks it holds, and hands back any step
// that takes too long, so that a deploy never leaves a lease to run out.
func (w *Worker) Run(ctx context.Context) {
	tasks, abort := context.WithCancelCause(context.WithoutCancel(ctx))
	defer abort(nil)
	defer context.AfterFunc(ctx, func() { time.AfterFunc(w.grace, func() { abort(errShutdown) }) })()
	var wg sync.WaitGroup
	wg.Go(func() {
		pollLoop(ctx, tasks, w.MaxWorkflows, func(ctx context.Context, n int32) ([]*pb.WorkflowTask, error) {
			res, err := w.client.PollWorkflowTask(ctx, &pb.PollWorkflowTaskRequest{Queue: w.queue, WorkerId: w.id, MaxTasks: n})
			return res.GetTasks(), err
		}, w.runWorkflow)
	})
	wg.Go(func() {
		pollLoop(ctx, tasks, w.MaxSteps, func(ctx context.Context, n int32) ([]*pb.StepTask, error) {
			res, err := w.client.PollStepTask(ctx, &pb.PollStepTaskRequest{Queue: w.queue, WorkerId: w.id, MaxTasks: n})
			return res.GetTasks(), err
		}, w.runStep)
	})
	wg.Wait()
}

// pollLoop keeps up to slots tasks running. A poll is never cut short by shutdown, because
// the server may already have handed out tasks in a reply that is still on its way.
func pollLoop[T any](ctx, background context.Context, slots int, fetch func(context.Context, int32) ([]T, error), handle func(context.Context, T)) {
	if slots == 0 {
		return
	}
	running := make(chan struct{}, slots)
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		select {
		case <-ctx.Done():
			return
		case running <- struct{}{}:
		}
		free := 1
		for free < slots && len(running) < slots {
			running <- struct{}{} // only this goroutine adds, so this cannot block
			free++
		}
		tasks, err := fetch(context.WithoutCancel(ctx), int32(free)) //nolint:gosec // a small slot count
		if err != nil {
			slog.Warn("poll failed", "error", err)
		}
		for range free - len(tasks) {
			<-running
		}
		for _, t := range tasks {
			wg.Go(func() {
				defer func() { <-running }()
				handle(background, t)
			})
		}
		if len(tasks) < free {
			sleep(ctx, pollInterval)
		}
	}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// final reports whether repeating a call cannot change the answer.
func final(err error) bool {
	switch connect.CodeOf(err) {
	case connect.CodeInvalidArgument, connect.CodeFailedPrecondition, connect.CodeNotFound, connect.CodeUnauthenticated:
		return true
	}
	return false
}

// report repeats a call until the server answers it. Reports carry a claim, so the server
// recognises repeats.
func report(ctx context.Context, call func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, reportFor)
	defer cancel()
	for delay := 50 * time.Millisecond; ; delay = min(2*delay, 2*time.Second) {
		err := call(ctx)
		if err == nil || final(err) || ctx.Err() != nil {
			return err
		}
		sleep(ctx, delay)
	}
}

func (w *Worker) runWorkflow(ctx context.Context, t *pb.WorkflowTask) {
	ctx = context.WithoutCancel(ctx)
	log := slog.With("run_id", t.RunId, "worker_id", w.id)
	d := w.replayTask(t)
	cause := errors.Join(d.mismatch, d.failure)
	if cause == nil {
		cause = report(ctx, func(ctx context.Context) error {
			_, err := w.client.CompleteWorkflowTask(ctx, &pb.CompleteWorkflowTaskRequest{RunId: t.RunId, WorkerId: w.id, Claim: t.Claim,
				SeenSeq: t.Events[len(t.Events)-1].Seq, Commands: d.commands, Close: d.close})
			return err
		})
		if connect.CodeOf(cause) != connect.CodeInvalidArgument {
			if cause != nil {
				log.Warn("workflow task not accepted", "error", cause)
			}
			return
		}
	}
	log.Error("workflow task failed", "error", cause)
	err := report(ctx, func(ctx context.Context) error {
		_, err := w.client.FailWorkflowTask(ctx, &pb.FailWorkflowTaskRequest{RunId: t.RunId, WorkerId: w.id, Claim: t.Claim,
			Error: &pb.Error{Message: cause.Error()}, Mismatch: d.mismatch != nil})
		return err
	})
	if err != nil {
		log.Warn("workflow failure not accepted", "error", err)
	}
}

func (w *Worker) replayTask(t *pb.WorkflowTask) decision {
	typ, err := workflowType(t.Events)
	if err != nil {
		return decision{failure: err}
	}
	fn, ok := w.flows[typ]
	if !ok {
		return decision{failure: errors.New("worker does not know workflow " + typ)}
	}
	return runReplay(t.RunId, fn, t.Events)
}

func (w *Worker) runStep(ctx context.Context, t *pb.StepTask) {
	log := slog.With("run_id", t.RunId, "step", t.Name, "attempt", t.Attempt, "worker_id", w.id)
	claim := &pb.StepClaim{RunId: t.RunId, CommandId: t.CommandId, WorkerId: w.id, Attempt: t.Attempt}
	out, err := w.callStep(ctx, t, claim)
	ctx = context.WithoutCancel(ctx) // reports go out even during shutdown
	if errors.Is(err, errClaimLost) {
		log.Warn("step abandoned", "error", err)
		return
	}
	if err == nil {
		err = report(ctx, func(ctx context.Context) error {
			_, err := w.client.CompleteStep(ctx, &pb.CompleteStepRequest{Claim: claim, Result: string(out)})
			return err
		})
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			if err != nil {
				log.Warn("step result not accepted", "error", err)
			}
			return
		}
		err = NonRetryable(err) // the server can never store this result
	}
	log.Info("step failed", "error", err)
	err = report(ctx, func(ctx context.Context) error {
		_, reportErr := w.client.FailStep(ctx, &pb.FailStepRequest{Claim: claim, Error: stepFailure(err), Release: errors.Is(err, errShutdown)})
		return reportErr
	})
	if err != nil {
		log.Warn("step failure not accepted", "error", err)
	}
}

// callStep runs the step's code, renewing the lease meanwhile. If the code ignores its
// deadline it is left behind, and the server hands the step to another worker.
func (w *Worker) callStep(ctx context.Context, t *pb.StepTask, claim *pb.StepClaim) ([]byte, error) {
	fn, ok := w.steps[t.Name]
	if !ok {
		return nil, errors.New("worker does not know step " + t.Name)
	}
	ctx, stop := context.WithCancelCause(withKey(ctx, t.RunId, t.CommandId))
	defer stop(nil)
	ctx, cancel := context.WithTimeout(ctx, t.StartToClose.AsDuration())
	defer cancel()
	go w.heartbeat(ctx, t.Lease.AsDuration()/3, claim, stop)

	type reply struct {
		out []byte
		err error
	}
	var r reply
	done := make(chan reply, 1)
	go func() {
		out, err := fn(ctx, []byte(t.Input))
		done <- reply{out, err}
	}()
	select {
	case r = <-done:
		return r.out, r.err
	case <-ctx.Done():
	}
	select {
	case r = <-done:
		if r.err == nil {
			return r.out, nil // it finished anyway
		}
	case <-time.After(pollInterval):
		r.err = errClaimLost
	}
	if cause := context.Cause(ctx); errors.Is(cause, errClaimLost) || errors.Is(cause, errShutdown) {
		return nil, cause
	}
	return nil, r.err
}

func (w *Worker) heartbeat(ctx context.Context, every time.Duration, claim *pb.StepClaim, stop context.CancelCauseFunc) {
	for {
		sleep(ctx, every)
		if ctx.Err() != nil {
			return
		}
		if _, err := w.client.HeartbeatStep(ctx, &pb.HeartbeatStepRequest{Claim: claim}); err != nil && final(err) {
			stop(errClaimLost)
			return
		}
	}
}
