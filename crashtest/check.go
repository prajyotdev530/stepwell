package main

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	sw "github.com/prajyotdev530/stepwell/sdk"
)

// rule is one thing that must always hold. query counts the violations.
type rule struct{ name, query string }

var rules = []rule{
	{"every started workflow reached a final state",
		`SELECT count(*) FROM runs WHERE status NOT IN ('completed','failed','cancelled')`},
	{"no step is scheduled twice or has two outcomes, and completed workflows have one outcome per step",
		`SELECT count(*) FROM (
		   SELECT 1 FROM events e JOIN runs r ON r.id = e.run_id WHERE e.command_id IS NOT NULL
		   GROUP BY e.run_id, e.command_id, r.status
		   HAVING count(*) FILTER (WHERE e.type = 'StepScheduled') > 1
		       OR count(*) FILTER (WHERE e.type IN ('StepCompleted','StepFailed')) > 1
		       OR (r.status = 'completed' AND count(*) FILTER (WHERE e.type = 'StepScheduled')
		           <> count(*) FILTER (WHERE e.type IN ('StepCompleted','StepFailed')))) v`},
	{"event numbers have no gaps",
		`SELECT count(*) FROM (
		   SELECT 1 FROM runs r JOIN events e ON e.run_id = r.id GROUP BY r.id, r.last_seq
		   HAVING count(*) <> r.last_seq OR max(e.seq) <> r.last_seq OR min(e.seq) <> 1) v`},
	{"no tasks or timers remain for closed workflows",
		`SELECT count(*) FROM runs r WHERE r.closed_at IS NOT NULL AND (
		   EXISTS (SELECT 1 FROM workflow_tasks t WHERE t.run_id = r.id) OR
		   EXISTS (SELECT 1 FROM step_tasks t WHERE t.run_id = r.id) OR
		   EXISTS (SELECT 1 FROM timers t WHERE t.run_id = r.id))`},
}

type verdict struct {
	rule       string
	violations int
	example    string
}

func checkDatabase(ctx context.Context, pool *pgxpool.Pool, started int) ([]verdict, error) {
	var out []verdict
	var saved int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM runs`).Scan(&saved); err != nil {
		return nil, err
	}
	out = append(out, verdict{rule: "every acknowledged start was saved", violations: started - saved})
	for _, r := range rules {
		v := verdict{rule: r.name}
		if err := pool.QueryRow(ctx, r.query).Scan(&v.violations); err != nil {
			return nil, fmt.Errorf("%s: %w", r.name, err)
		}
		out = append(out, v)
	}
	return out, nil
}

// checkReplay replays every closed run's full history.
func checkReplay(ctx context.Context, pool *pgxpool.Pool) (verdict, error) {
	v := verdict{rule: "replaying every history gives the same commands"}
	rows, err := pool.Query(ctx, `SELECT e.run_id::text, e.seq, e.type, coalesce(e.command_id, 0), e.payload::text, e.created_at
		FROM events e JOIN runs r ON r.id = e.run_id WHERE r.closed_at IS NOT NULL ORDER BY e.run_id, e.seq`)
	if err != nil {
		return v, err
	}
	defer rows.Close()
	var run string
	var events []*pb.Event
	replay := func() {
		if len(events) == 0 {
			return
		}
		if err := sw.CheckReplay(workflow, run, events); err != nil {
			v.violations++
			v.example = run + ": " + err.Error()
		}
	}
	for rows.Next() {
		var id string
		e := &pb.Event{}
		var at time.Time
		if err := rows.Scan(&id, &e.Seq, &e.Type, &e.CommandId, &e.Payload, &at); err != nil {
			return v, err
		}
		e.CreatedAt = timestamppb.New(at)
		if id != run {
			replay()
			run, events = id, nil
		}
		events = append(events, e)
	}
	replay()
	return v, rows.Err()
}
