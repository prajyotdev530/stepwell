package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	"github.com/prajyotdev530/stepwell/internal/history"
	"github.com/prajyotdev530/stepwell/internal/store"
)

type WorkflowTask struct {
	RunID  pgtype.UUID
	Claim  int64
	Events []store.Event
}

// Completion is what a worker decided after replaying a run up to event SeenSeq.
type Completion struct {
	RunID    pgtype.UUID
	WorkerID string
	Claim    int64
	SeenSeq  int64
	Commands []*pb.Command
	Close    *pb.CloseRun
}

func (e *Engine) PollWorkflowTasks(ctx context.Context, queue, worker string, limit int32) ([]WorkflowTask, error) {
	claimed, err := e.q.ClaimWorkflowTasks(ctx, store.ClaimWorkflowTasksParams{
		Queue: queue, WorkerID: worker, MaxTasks: limit, Lease: interval(e.set.WorkflowLease),
	})
	if err != nil {
		return nil, err
	}
	tasks := make([]WorkflowTask, 0, len(claimed))
	for _, t := range claimed {
		e.met.claimed("workflow", t.ReadyAt, t.ClaimedAt, t.Expired)
		events, err := e.q.GetEvents(ctx, t.RunID)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, WorkflowTask{RunID: t.RunID, Claim: t.Claim, Events: events})
	}
	return tasks, nil
}

func (c *change) lockWorkflowTask(ctx context.Context, worker string, claim int64) (store.WorkflowTask, error) {
	if !c.open() {
		return store.WorkflowTask{}, ErrClosed
	}
	task, err := c.LockWorkflowTask(ctx, c.run.ID)
	if err != nil {
		return task, err
	}
	if !claimMatches(task.WorkerID, task.Claim, worker, claim) {
		return task, ErrStaleClaim
	}
	return task, nil
}

// CompleteWorkflowTask saves everything one replay decided. It reports false if the workflow
// tried to finish while a signal or cancel request it hasn't seen was waiting; nothing is
// saved then, and the workflow is replayed again at once.
func (e *Engine) CompleteWorkflowTask(ctx context.Context, d Completion) (bool, error) {
	accepted := true
	err := e.withRun(ctx, byID(ctx, d.RunID), func(c *change) error {
		if _, err := c.lockWorkflowTask(ctx, d.WorkerID, d.Claim); err != nil {
			return err
		}
		if d.Close != nil {
			unseen, err := c.UnseenSignalOrCancel(ctx, store.UnseenSignalOrCancelParams{RunID: c.run.ID, Seq: d.SeenSeq})
			if err != nil {
				return err
			}
			if unseen {
				accepted = false
				return c.ReleaseWorkflowTask(ctx, store.ReleaseWorkflowTaskParams{RunID: c.run.ID, Ready: true})
			}
		}
		behind := c.run.LastSeq > d.SeenSeq
		if d.Close == nil && c.run.LastSeq+int64(len(d.Commands)) >= history.MaxEvents {
			return c.close(ctx, &pb.CloseRun{Status: "failed", Error: &pb.Error{
				Message: fmt.Sprintf("history reached the limit of %d events", history.MaxEvents)}})
		}
		for _, cmd := range d.Commands {
			if err := c.schedule(ctx, cmd, d.Close != nil); err != nil {
				return err
			}
		}
		if d.Close != nil {
			return c.close(ctx, d.Close)
		}
		if c.run.Status == "blocked" || c.run.Error != nil {
			if err := c.SetRunHealth(ctx, store.SetRunHealthParams{ID: c.run.ID, Status: "running"}); err != nil {
				return err
			}
		}
		return c.ReleaseWorkflowTask(ctx, store.ReleaseWorkflowTaskParams{RunID: c.run.ID, Ready: behind})
	})
	return accepted, err
}

// schedule saves a command's event and, unless the run is closing, the task that carries it out.
func (c *change) schedule(ctx context.Context, cmd *pb.Command, closing bool) error {
	id := cmd.CommandId
	switch k := cmd.Kind.(type) {
	case *pb.Command_ScheduleStep:
		s := k.ScheduleStep
		if err := checkJSON("step input", json.RawMessage(s.Input)); err != nil {
			return err
		}
		if s.Retry.GetMaxAttempts() < 1 || s.StartToClose.AsDuration() <= 0 {
			return fmt.Errorf("%w: step %s needs at least one attempt and a time limit", ErrInvalid, s.Name)
		}
		if err := c.add(history.StepScheduled, id, "", history.Scheduled{Name: s.Name, Input: json.RawMessage(s.Input), MaxAttempts: s.Retry.MaxAttempts}); err != nil || closing {
			return err
		}
		policy, err := json.Marshal(delays{s.Retry.Initial.AsDuration().Milliseconds(), s.Retry.Max.AsDuration().Milliseconds()})
		if err != nil {
			return err
		}
		c.tasks = append(c.tasks, func() error {
			return c.InsertStepTask(ctx, store.InsertStepTaskParams{
				RunID: c.run.ID, CommandID: id, Queue: c.run.Queue, Name: s.Name, Input: json.RawMessage(s.Input),
				MaxAttempts: s.Retry.MaxAttempts, Backoff: policy, StartToClose: interval(s.StartToClose.AsDuration()),
			})
		})
		return nil
	case *pb.Command_StartTimer:
		d := k.StartTimer.Duration.AsDuration()
		if err := c.add(history.TimerStarted, id, "", history.Timer{Millis: d.Milliseconds()}); err != nil || closing {
			return err
		}
		c.startTimer(ctx, id, d)
		return nil
	case *pb.Command_WaitSignal:
		wait := history.SignalWait{Name: k.WaitSignal.Name}
		if limit := k.WaitSignal.Limit; limit != nil {
			ms := limit.AsDuration().Milliseconds()
			wait.Millis = &ms
		}
		if err := c.add(history.SignalWaitStarted, id, "", wait); err != nil || closing || wait.Millis == nil {
			return err
		}
		c.startTimer(ctx, id, k.WaitSignal.Limit.AsDuration())
		return nil
	}
	return fmt.Errorf("%w: command %d has no kind", ErrInvalid, id)
}

func (c *change) startTimer(ctx context.Context, id int64, d time.Duration) {
	c.tasks = append(c.tasks, func() error {
		return c.InsertTimer(ctx, store.InsertTimerParams{RunID: c.run.ID, CommandID: id, Delay: interval(d)})
	})
}

func (c *change) close(ctx context.Context, d *pb.CloseRun) error {
	closed := history.Closed{Error: toError(d.Error)}
	params := store.CloseRunParams{ID: c.run.ID, Status: d.Status}
	typ := map[string]string{"completed": history.WorkflowCompleted, "failed": history.WorkflowFailed, "cancelled": history.WorkflowCancelled}[d.Status]
	if typ == "" {
		return fmt.Errorf("%w: cannot close a run as %q", ErrInvalid, d.Status)
	}
	if d.Status == "completed" {
		closed.Result = json.RawMessage(d.Result)
		if err := checkJSON("result", closed.Result); err != nil {
			return err
		}
		params.Result = closed.Result
	}
	if closed.Error != nil {
		raw, err := json.Marshal(closed.Error)
		if err != nil {
			return err
		}
		params.Error = raw
	}
	if err := c.add(typ, 0, "", closed); err != nil {
		return err
	}
	if err := c.CloseRun(ctx, params); err != nil {
		return err
	}
	if err := c.DeleteRunWorkflowTask(ctx, c.run.ID); err != nil {
		return err
	}
	if err := c.DeleteRunStepTasks(ctx, c.run.ID); err != nil {
		return err
	}
	return c.DeleteRunTimers(ctx, c.run.ID)
}

// FailWorkflowTask keeps the run open so that a fixed worker can carry on. A mismatch between
// code and history marks it blocked.
func (e *Engine) FailWorkflowTask(ctx context.Context, runID pgtype.UUID, worker string, claim int64, cause *pb.Error, mismatch bool) error {
	return e.withRun(ctx, byID(ctx, runID), func(c *change) error {
		task, err := c.lockWorkflowTask(ctx, worker, claim)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(toError(cause))
		if err != nil {
			return err
		}
		status, delay := c.run.Status, backoff(time.Second, time.Minute, task.Failures+1)
		if mismatch {
			status, delay = "blocked", e.set.BlockedRetry
		}
		if err := c.SetRunHealth(ctx, store.SetRunHealthParams{ID: runID, Status: status, Error: raw}); err != nil {
			return err
		}
		return c.RetryWorkflowTask(ctx, store.RetryWorkflowTaskParams{RunID: runID, Delay: interval(delay)})
	})
}
