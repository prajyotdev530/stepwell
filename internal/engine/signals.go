package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/prajyotdev530/stepwell/internal/history"
	"github.com/prajyotdev530/stepwell/internal/store"
)

// SignalWorkflow saves a signal. Sending the same signal ID again changes nothing.
func (e *Engine) SignalWorkflow(ctx context.Context, workflowID, name, signalID string, payload json.RawMessage) error {
	if name == "" || signalID == "" {
		return fmt.Errorf("%w: signal name and ID are required", ErrInvalid)
	}
	if err := checkJSON("signal", payload); err != nil {
		return err
	}
	return e.withRun(ctx, byWorkflowID(ctx, workflowID), func(c *change) error {
		repeat, err := c.SignalExists(ctx, store.SignalExistsParams{RunID: c.run.ID, DedupeKey: pgtype.Text{String: signalID, Valid: true}})
		if err != nil || repeat {
			return err
		}
		if !c.open() {
			return ErrClosed
		}
		if c.run.LastSeq >= history.MaxEvents {
			return fmt.Errorf("%w: history is full", ErrInvalid)
		}
		if err := c.add(history.SignalReceived, 0, signalID, history.Signal{Name: name, Payload: payload}); err != nil {
			return err
		}
		return c.WakeWorkflow(ctx, c.run.ID)
	})
}

// CancelWorkflow asks a workflow to stop. The workflow sees it at its next wait and can clean up.
func (e *Engine) CancelWorkflow(ctx context.Context, workflowID string) error {
	return e.withRun(ctx, byWorkflowID(ctx, workflowID), func(c *change) error {
		repeat, err := c.CancelRequested(ctx, c.run.ID)
		if err != nil || repeat {
			return err
		}
		if !c.open() {
			return ErrClosed
		}
		if err := c.add(history.CancelRequested, 0, "", struct{}{}); err != nil {
			return err
		}
		return c.WakeWorkflow(ctx, c.run.ID)
	})
}

// fireTimers saves TimerFired for each due timer. Only the server that deletes the row saves it.
func (e *Engine) fireTimers(ctx context.Context) error {
	due, err := e.q.DueTimers(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, t := range due {
		errs = append(errs, e.withRun(ctx, byID(ctx, t.RunID), func(c *change) error {
			deleted, err := c.DeleteTimer(ctx, store.DeleteTimerParams(t))
			if err != nil || deleted == 0 {
				return err
			}
			if err := c.add(history.TimerFired, t.CommandID, "", struct{}{}); err != nil {
				return err
			}
			return c.WakeWorkflow(ctx, c.run.ID)
		}))
	}
	return errors.Join(errs...)
}
