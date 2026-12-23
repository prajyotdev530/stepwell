-- name: InsertRun :one
INSERT INTO runs (id, workflow_id, type, queue, status, input)
VALUES (gen_random_uuid(), $1, $2, $3, 'running', $4)
ON CONFLICT (workflow_id) DO NOTHING
RETURNING id;

-- name: GetRunByWorkflowID :one
SELECT * FROM runs WHERE workflow_id = $1;

-- name: ListRuns :many
SELECT * FROM runs
WHERE sqlc.arg(status)::text = '' OR status = sqlc.arg(status)::text
ORDER BY created_at DESC, id
LIMIT sqlc.arg(max_rows);

-- name: LockRun :one
SELECT * FROM runs WHERE id = $1 FOR UPDATE;

-- name: LockRunByWorkflowID :one
SELECT * FROM runs WHERE workflow_id = $1 FOR UPDATE;

-- name: SetLastSeq :exec
UPDATE runs SET last_seq = $2 WHERE id = $1;

-- name: SetRunHealth :exec
UPDATE runs SET status = $2, error = $3 WHERE id = $1;

-- name: CloseRun :exec
UPDATE runs SET status = $2, result = $3, error = $4, closed_at = clock_timestamp() WHERE id = $1;

-- name: AppendEvents :exec
-- clock_timestamp, not now(): the transaction may have waited for the run lock, and event
-- times must rise with seq because sw.Now is read from them.
INSERT INTO events (run_id, seq, type, command_id, dedupe_key, payload, created_at)
SELECT sqlc.arg(run_id)::uuid, e.seq, e.type, NULLIF(e.command_id, 0), NULLIF(e.dedupe_key, ''), e.payload::jsonb, clock_timestamp()
FROM (SELECT unnest(sqlc.arg(seqs)::bigint[]) AS seq,
             unnest(sqlc.arg(types)::text[]) AS type,
             unnest(sqlc.arg(command_ids)::bigint[]) AS command_id,
             unnest(sqlc.arg(dedupe_keys)::text[]) AS dedupe_key,
             unnest(sqlc.arg(payloads)::text[]) AS payload) e
ORDER BY e.seq;

-- name: GetEvents :many
SELECT * FROM events WHERE run_id = $1 ORDER BY seq;

-- name: GetOutcome :one
SELECT * FROM events
WHERE run_id = $1 AND command_id = $2 AND type IN ('StepCompleted','StepFailed','TimerFired');

-- name: SignalExists :one
SELECT EXISTS (SELECT 1 FROM events WHERE run_id = $1 AND dedupe_key = $2);

-- name: CancelRequested :one
SELECT EXISTS (SELECT 1 FROM events WHERE run_id = $1 AND type = 'CancelRequested');

-- name: UnseenSignalOrCancel :one
SELECT EXISTS (SELECT 1 FROM events
  WHERE run_id = $1 AND seq > $2 AND type IN ('SignalReceived','CancelRequested'));

-- name: InsertWorkflowTask :exec
INSERT INTO workflow_tasks (run_id, queue, available_at) VALUES ($1, $2, now());

-- name: ClaimWorkflowTasks :many
WITH next AS (
  SELECT w.run_id, w.available_at, w.worker_id FROM workflow_tasks w
  WHERE w.queue = sqlc.arg(queue) AND w.available_at <= now()
  ORDER BY w.available_at
  LIMIT sqlc.arg(max_tasks)
  FOR UPDATE SKIP LOCKED
)
UPDATE workflow_tasks t
SET claim = t.claim + 1,
    worker_id = sqlc.arg(worker_id)::text,
    available_at = now() + sqlc.arg(lease)::interval
FROM next n
WHERE t.run_id = n.run_id
RETURNING t.run_id, t.claim, n.available_at AS ready_at, now()::timestamptz AS claimed_at,
  (n.worker_id IS NOT NULL)::bool AS expired;

-- name: LockWorkflowTask :one
SELECT * FROM workflow_tasks WHERE run_id = $1 FOR UPDATE;

-- name: WakeWorkflow :exec
-- A held task is left alone: its completion notices the new event by comparing seq.
UPDATE workflow_tasks SET available_at = LEAST(available_at, now())
WHERE run_id = $1 AND worker_id IS NULL;

-- name: ReleaseWorkflowTask :exec
UPDATE workflow_tasks
SET worker_id = NULL, failures = 0,
    available_at = CASE WHEN sqlc.arg(ready)::bool THEN now() ELSE 'infinity'::timestamptz END
WHERE run_id = sqlc.arg(run_id);

-- name: RetryWorkflowTask :exec
UPDATE workflow_tasks
SET worker_id = NULL, failures = failures + 1, available_at = now() + sqlc.arg(delay)::interval
WHERE run_id = sqlc.arg(run_id);

-- name: InsertStepTask :exec
INSERT INTO step_tasks (run_id, command_id, queue, name, input, max_attempts, backoff, start_to_close, available_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now());

-- name: ClaimStepTasks :many
WITH next AS (
  SELECT s.run_id, s.command_id, s.available_at, s.worker_id, s.deadline FROM step_tasks s
  WHERE s.queue = sqlc.arg(queue) AND s.available_at <= now() AND s.attempt < s.max_attempts
  ORDER BY s.available_at
  LIMIT sqlc.arg(max_tasks)
  FOR UPDATE SKIP LOCKED
)
UPDATE step_tasks t
SET attempt = t.attempt + 1,
    worker_id = sqlc.arg(worker_id)::text,
    deadline = now() + t.start_to_close,
    available_at = LEAST(now() + sqlc.arg(lease)::interval, now() + t.start_to_close),
    last_error = CASE
      WHEN n.worker_id IS NULL THEN t.last_error
      WHEN n.available_at >= n.deadline THEN jsonb_build_object('message', 'attempt timed out on ' || n.worker_id)
      ELSE jsonb_build_object('message', 'lease expired on ' || n.worker_id) END
FROM next n
WHERE t.run_id = n.run_id AND t.command_id = n.command_id
RETURNING t.run_id, t.command_id, t.name, t.input, t.attempt, t.start_to_close,
  n.available_at AS ready_at, now()::timestamptz AS claimed_at, (n.worker_id IS NOT NULL)::bool AS expired;

-- name: LockStepTask :one
SELECT * FROM step_tasks WHERE run_id = $1 AND command_id = $2 FOR UPDATE;

-- name: GetStepTasks :many
SELECT * FROM step_tasks WHERE run_id = $1 ORDER BY command_id;

-- name: HeartbeatStep :execrows
UPDATE step_tasks SET available_at = LEAST(now() + sqlc.arg(lease)::interval, deadline)
WHERE run_id = sqlc.arg(run_id) AND command_id = sqlc.arg(command_id)
  AND worker_id = sqlc.arg(worker_id)::text AND attempt = sqlc.arg(attempt);

-- name: RetryStepTask :exec
UPDATE step_tasks
SET worker_id = NULL, last_error = $3, available_at = now() + sqlc.arg(delay)::interval
WHERE run_id = $1 AND command_id = $2;

-- name: ReleaseStepTask :execrows
UPDATE step_tasks
SET worker_id = NULL, available_at = now(),
    max_attempts = LEAST(max_attempts::bigint + 1, 2147483647)::int,
    last_error = jsonb_build_object('message', 'released by ' || worker_id || ' while shutting down')
WHERE run_id = sqlc.arg(run_id) AND command_id = sqlc.arg(command_id)
  AND worker_id = sqlc.arg(worker_id)::text AND attempt = sqlc.arg(attempt);

-- name: Now :one
SELECT clock_timestamp()::timestamptz;

-- name: DeleteStepTask :exec
DELETE FROM step_tasks WHERE run_id = $1 AND command_id = $2;

-- name: ExhaustedStepTasks :many
SELECT run_id, command_id FROM step_tasks
WHERE available_at <= now() AND attempt >= max_attempts
LIMIT 100;

-- name: LockExhaustedStepTask :one
SELECT * FROM step_tasks
WHERE run_id = $1 AND command_id = $2 AND available_at <= now() AND attempt >= max_attempts
FOR UPDATE;

-- name: InsertTimer :exec
INSERT INTO timers (run_id, command_id, fire_at)
VALUES (sqlc.arg(run_id), sqlc.arg(command_id), clock_timestamp() + sqlc.arg(delay)::interval);

-- name: DueTimers :many
SELECT run_id, command_id FROM timers WHERE fire_at <= now() ORDER BY fire_at LIMIT 100;

-- name: DeleteTimer :execrows
DELETE FROM timers WHERE run_id = $1 AND command_id = $2;

-- name: DeleteRunWorkflowTask :exec
DELETE FROM workflow_tasks WHERE run_id = $1;

-- name: DeleteRunStepTasks :exec
DELETE FROM step_tasks WHERE run_id = $1;

-- name: DeleteRunTimers :exec
DELETE FROM timers WHERE run_id = $1;
