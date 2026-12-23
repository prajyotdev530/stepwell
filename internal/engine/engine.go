// Package engine holds every state change Stepwell can make. Each one is a single
// PostgreSQL transaction that locks the run first and task rows second.
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	"github.com/prajyotdev530/stepwell/internal/history"
	"github.com/prajyotdev530/stepwell/internal/store"
)

var (
	ErrNotFound   = errors.New("not found")
	ErrStaleClaim = errors.New("claim is no longer held")
	ErrClosed     = errors.New("run is closed")
	ErrInvalid    = errors.New("invalid request")
)

// Settings are lease lengths and similar limits. Tests shorten them.
type Settings struct {
	StepLease     time.Duration
	WorkflowLease time.Duration
	BlockedRetry  time.Duration
}

func DefaultSettings() Settings {
	return Settings{StepLease: 30 * time.Second, WorkflowLease: 10 * time.Second, BlockedRetry: time.Minute}
}

type Engine struct {
	pool *pgxpool.Pool
	q    *store.Queries
	set  Settings
	log  *slog.Logger
	met  metrics
}

func New(pool *pgxpool.Pool, set Settings, log *slog.Logger) *Engine {
	return &Engine{pool: pool, q: store.New(pool), set: set, log: log, met: newMetrics()}
}

// change collects what one transaction does to a locked run.
type change struct {
	*store.Queries
	run    store.Run
	events store.AppendEventsParams
	// tasks run after the events are saved, so that a timer's delay starts after its event.
	tasks []func() error
}

func (c *change) add(typ string, commandID int64, dedupeKey string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	c.run.LastSeq++
	c.events.Seqs = append(c.events.Seqs, c.run.LastSeq)
	c.events.Types = append(c.events.Types, typ)
	c.events.CommandIds = append(c.events.CommandIds, commandID)
	c.events.DedupeKeys = append(c.events.DedupeKeys, dedupeKey)
	c.events.Payloads = append(c.events.Payloads, string(raw))
	return nil
}

func (c *change) open() bool { return c.run.Status == "running" || c.run.Status == "blocked" }

// withRun locks one run, applies fn, and saves the events it added, all in one transaction.
func (e *Engine) withRun(ctx context.Context, lock func(*store.Queries) (store.Run, error), fn func(*change) error) error {
	err := pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
		c := &change{Queries: store.New(tx)}
		var err error
		if c.run, err = lock(c.Queries); err != nil {
			return err
		}
		before := c.run.LastSeq
		if err := fn(c); err != nil || c.run.LastSeq == before {
			return err
		}
		if before < history.WarnEvents && c.run.LastSeq >= history.WarnEvents {
			e.log.Warn("history is getting long", "workflow_id", c.run.WorkflowID, "events", c.run.LastSeq)
		}
		c.events.RunID = c.run.ID
		if err := c.AppendEvents(ctx, c.events); err != nil {
			return err
		}
		if err := c.SetLastSeq(ctx, store.SetLastSeqParams{ID: c.run.ID, LastSeq: c.run.LastSeq}); err != nil {
			return err
		}
		for _, save := range c.tasks {
			if err := save(); err != nil {
				return err
			}
		}
		return nil
	})
	return translate(err)
}

func byID(ctx context.Context, id pgtype.UUID) func(*store.Queries) (store.Run, error) {
	return func(q *store.Queries) (store.Run, error) { return q.LockRun(ctx, id) }
}

func byWorkflowID(ctx context.Context, id string) func(*store.Queries) (store.Run, error) {
	return func(q *store.Queries) (store.Run, error) { return q.LockRunByWorkflowID(ctx, id) }
}

func translate(err error) error {
	var pg *pgconn.PgError
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return ErrNotFound
	case errors.As(err, &pg) && pg.Code[:2] == "22": // data PostgreSQL cannot store, such as \u0000 in jsonb
		return fmt.Errorf("%w: %s", ErrInvalid, pg.Message)
	}
	return err
}

func ParseID(s string) (pgtype.UUID, error) {
	var id pgtype.UUID
	if err := id.Scan(s); err != nil || !id.Valid {
		return id, fmt.Errorf("%w: bad run ID %q", ErrInvalid, s)
	}
	return id, nil
}

func checkJSON(what string, raw json.RawMessage) error {
	if len(raw) > history.MaxPayload {
		return fmt.Errorf("%w: %s is %d bytes, limit is %d", ErrInvalid, what, len(raw), history.MaxPayload)
	}
	if !json.Valid(raw) {
		return fmt.Errorf("%w: %s is not valid JSON", ErrInvalid, what)
	}
	return nil
}

func interval(d time.Duration) pgtype.Interval {
	return pgtype.Interval{Microseconds: d.Microseconds(), Valid: true}
}

// Duration converts an interval column.
func Duration(i pgtype.Interval) time.Duration {
	return time.Duration(i.Microseconds)*time.Microsecond + time.Duration(i.Days)*24*time.Hour
}

// claimMatches is the one check that stops a slow worker from overwriting newer work.
func claimMatches(holder pgtype.Text, claim int64, worker string, reported int64) bool {
	return holder.Valid && holder.String == worker && claim == reported
}

// backoff doubles the delay per attempt and takes up to a fifth off at random, so that steps
// that failed together don't all return together.
func backoff(initial, limit time.Duration, attempt int32) time.Duration {
	d := initial
	for i := int32(1); i < attempt && d < limit; i++ {
		d *= 2
	}
	d = min(d, limit)
	return d - time.Duration(rand.Float64()*0.2*float64(d)) //nolint:gosec // jitter, not a secret
}

// StartWorkflow saves a new run. Starting the same workflow ID again returns the first run.
func (e *Engine) StartWorkflow(ctx context.Context, workflowID, typ, queue string, input json.RawMessage) (store.Run, error) {
	if workflowID == "" || typ == "" || queue == "" {
		return store.Run{}, fmt.Errorf("%w: workflow ID, type and queue are required", ErrInvalid)
	}
	if err := checkJSON("input", input); err != nil {
		return store.Run{}, err
	}
	err := pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		id, err := q.InsertRun(ctx, store.InsertRunParams{WorkflowID: workflowID, Type: typ, Queue: queue, Input: input})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		c := &change{Queries: q}
		if err := c.add(history.WorkflowStarted, 0, "", history.Started{Type: typ, Input: input}); err != nil {
			return err
		}
		c.events.RunID = id
		if err := q.AppendEvents(ctx, c.events); err != nil {
			return err
		}
		if err := q.SetLastSeq(ctx, store.SetLastSeqParams{ID: id, LastSeq: 1}); err != nil {
			return err
		}
		return q.InsertWorkflowTask(ctx, store.InsertWorkflowTaskParams{RunID: id, Queue: queue})
	})
	if err != nil {
		return store.Run{}, translate(err)
	}
	return e.GetRun(ctx, workflowID)
}

func (e *Engine) GetRun(ctx context.Context, workflowID string) (store.Run, error) {
	run, err := e.q.GetRunByWorkflowID(ctx, workflowID)
	return run, translate(err)
}

func (e *Engine) GetHistory(ctx context.Context, runID pgtype.UUID) ([]store.Event, error) {
	return e.q.GetEvents(ctx, runID)
}

func toError(p *pb.Error) *history.Error {
	if p == nil {
		return nil
	}
	return &history.Error{Message: p.Message, NonRetryable: p.NonRetryable}
}

func (e *Engine) StepLease() time.Duration { return e.set.StepLease }

// ListRuns returns the newest runs, optionally with one status only.
func (e *Engine) ListRuns(ctx context.Context, status string, limit int32) ([]store.Run, error) {
	if limit <= 0 || limit > 200 {
		limit = 200
	}
	return e.q.ListRuns(ctx, store.ListRunsParams{Status: status, MaxRows: limit})
}

func (e *Engine) PendingSteps(ctx context.Context, runID pgtype.UUID) ([]store.StepTask, error) {
	return e.q.GetStepTasks(ctx, runID)
}
