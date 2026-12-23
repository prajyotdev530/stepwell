package engine

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	"github.com/prajyotdev530/stepwell/internal/history"
	"github.com/prajyotdev530/stepwell/internal/store"
)

// delays is the backoff column of step_tasks.
type delays struct {
	InitialMS int64 `json:"initial_ms"`
	MaxMS     int64 `json:"max_ms"`
}

// StepClaim names one attempt of one step by one worker.
type StepClaim struct {
	RunID     pgtype.UUID
	CommandID int64
	WorkerID  string
	Attempt   int32
}

func (e *Engine) PollStepTasks(ctx context.Context, queue, worker string, limit int32) ([]store.ClaimStepTasksRow, error) {
	return e.q.ClaimStepTasks(ctx, store.ClaimStepTasksParams{
		Queue: queue, WorkerID: worker, MaxTasks: limit, Lease: interval(e.set.StepLease),
	})
}

// lockStepTask returns the caller's task, or done if this very attempt was already reported.
func (c *change) lockStepTask(ctx context.Context, s StepClaim) (task store.StepTask, done bool, err error) {
	task, err = c.LockStepTask(ctx, store.LockStepTaskParams{RunID: s.RunID, CommandID: s.CommandID})
	if errors.Is(err, pgx.ErrNoRows) {
		return task, c.reported(ctx, s), closedOrStale(c)
	}
	if err != nil {
		return task, false, err
	}
	if !claimMatches(task.WorkerID, int64(task.Attempt), s.WorkerID, int64(s.Attempt)) {
		return task, false, ErrStaleClaim
	}
	return task, false, nil
}

func closedOrStale(c *change) error {
	if !c.open() {
		return ErrClosed
	}
	return ErrStaleClaim
}

func (c *change) reported(ctx context.Context, s StepClaim) bool {
	event, err := c.GetOutcome(ctx, store.GetOutcomeParams{RunID: s.RunID, CommandID: pgtype.Int8{Int64: s.CommandID, Valid: true}})
	var saved history.Outcome
	return err == nil && json.Unmarshal(event.Payload, &saved) == nil && saved.Attempt == s.Attempt && saved.WorkerID == s.WorkerID
}

// finish saves a step's one outcome and wakes the workflow.
func (c *change) finish(ctx context.Context, typ string, task store.StepTask, o history.Outcome) error {
	o.Attempt, o.WorkerID, o.LastError = task.Attempt, task.WorkerID.String, task.LastError
	claimedAt := task.Deadline.Time.Add(-Duration(task.StartToClose))
	o.ClaimedAt = &claimedAt
	if err := c.add(typ, task.CommandID, "", o); err != nil {
		return err
	}
	if err := c.DeleteStepTask(ctx, store.DeleteStepTaskParams{RunID: task.RunID, CommandID: task.CommandID}); err != nil {
		return err
	}
	return c.WakeWorkflow(ctx, task.RunID)
}

func (e *Engine) CompleteStep(ctx context.Context, s StepClaim, result json.RawMessage) error {
	if err := checkJSON("step result", result); err != nil {
		return err
	}
	return e.withRun(ctx, byID(ctx, s.RunID), func(c *change) error {
		task, done, err := c.lockStepTask(ctx, s)
		if done {
			return nil
		}
		if err != nil {
			return err
		}
		return c.finish(ctx, history.StepCompleted, task, history.Outcome{Result: result})
	})
}

// FailStep schedules another attempt, or saves StepFailed if there are none left.
func (e *Engine) FailStep(ctx context.Context, s StepClaim, cause *pb.Error) error {
	return e.withRun(ctx, byID(ctx, s.RunID), func(c *change) error {
		task, done, err := c.lockStepTask(ctx, s)
		if done || (errors.Is(err, ErrStaleClaim) && !task.WorkerID.Valid && task.Attempt == s.Attempt) {
			return nil // a repeat of a report whose reply was lost
		}
		if err != nil {
			return err
		}
		if cause.GetNonRetryable() || task.Attempt >= task.MaxAttempts {
			return c.finish(ctx, history.StepFailed, task, history.Outcome{Error: toError(cause)})
		}
		var d delays
		if err := json.Unmarshal(task.Backoff, &d); err != nil {
			return err
		}
		raw, err := json.Marshal(toError(cause))
		if err != nil {
			return err
		}
		delay := backoff(time.Duration(d.InitialMS)*time.Millisecond, time.Duration(d.MaxMS)*time.Millisecond, task.Attempt)
		return c.RetryStepTask(ctx, store.RetryStepTaskParams{RunID: s.RunID, CommandID: s.CommandID, LastError: raw, Delay: interval(delay)})
	})
}

// HeartbeatStep renews a lease, but never past the attempt's deadline.
func (e *Engine) HeartbeatStep(ctx context.Context, s StepClaim) error {
	n, err := e.q.HeartbeatStep(ctx, store.HeartbeatStepParams{
		RunID: s.RunID, CommandID: s.CommandID, WorkerID: s.WorkerID, Attempt: s.Attempt, Lease: interval(e.set.StepLease),
	})
	if err == nil && n == 0 {
		return ErrStaleClaim
	}
	return err
}
