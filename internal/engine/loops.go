package engine

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/prajyotdev530/stepwell/internal/history"
	"github.com/prajyotdev530/stepwell/internal/store"
)

// Run does the work no worker asks for, until ctx is done. Every server runs it; the row
// locks decide which one acts.
func (e *Engine) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Go(func() { e.every(ctx, time.Second, "fail exhausted steps", e.failExhausted) })
	wg.Go(func() { e.every(ctx, 100*time.Millisecond, "fire timers", e.fireTimers) })
	wg.Wait()
}

func (e *Engine) every(ctx context.Context, interval time.Duration, what string, do func(context.Context) error) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if err := do(ctx); err != nil && ctx.Err() == nil {
				e.log.Warn(what, "error", err)
			}
		}
	}
}

// failExhausted closes steps whose last attempt ended without a report, for example because
// the step crashes every worker that runs it.
func (e *Engine) failExhausted(ctx context.Context) error {
	rows, err := e.q.ExhaustedStepTasks(ctx)
	if err != nil {
		return err
	}
	for _, r := range rows {
		expired := false
		err := e.withRun(ctx, byID(ctx, r.RunID), func(c *change) error {
			task, err := c.LockExhaustedStepTask(ctx, store.LockExhaustedStepTaskParams(r))
			if errors.Is(err, pgx.ErrNoRows) {
				return nil // a heartbeat, a report or another server got here first
			}
			if err != nil {
				return err
			}
			expired = true
			return c.finish(ctx, history.StepFailed, task, history.Outcome{Error: &history.Error{Message: "last attempt ended without a report from " + task.WorkerID.String}})
		})
		if err != nil {
			return err
		}
		if expired {
			e.met.expired.WithLabelValues("step").Inc()
		}
	}
	return nil
}
