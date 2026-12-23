-- +goose Up
CREATE TABLE runs (
  id          uuid PRIMARY KEY,
  workflow_id text NOT NULL UNIQUE,
  type        text NOT NULL,
  queue       text NOT NULL,
  status      text NOT NULL CHECK (status IN ('running','blocked','completed','failed','cancelled')),
  input       jsonb NOT NULL,
  result      jsonb,
  error       jsonb,
  last_seq    bigint NOT NULL DEFAULT 0,
  created_at  timestamptz NOT NULL DEFAULT now(),
  closed_at   timestamptz
);

CREATE TABLE events (
  run_id     uuid NOT NULL REFERENCES runs(id),
  seq        bigint NOT NULL,
  type       text NOT NULL,
  command_id bigint,
  dedupe_key text,
  payload    jsonb NOT NULL DEFAULT '{}',
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, seq)
);
CREATE UNIQUE INDEX one_outcome ON events (run_id, command_id)
  WHERE type IN ('StepCompleted','StepFailed','TimerFired');
CREATE UNIQUE INDEX one_signal ON events (run_id, dedupe_key)
  WHERE dedupe_key IS NOT NULL;

CREATE TABLE workflow_tasks (
  run_id       uuid PRIMARY KEY REFERENCES runs(id),
  queue        text NOT NULL,
  available_at timestamptz NOT NULL,
  worker_id    text,
  claim        bigint NOT NULL DEFAULT 0,
  failures     int NOT NULL DEFAULT 0
);

CREATE TABLE step_tasks (
  run_id         uuid NOT NULL REFERENCES runs(id),
  command_id     bigint NOT NULL,
  queue          text NOT NULL,
  name           text NOT NULL,
  input          jsonb NOT NULL,
  attempt        int NOT NULL DEFAULT 0,
  max_attempts   int NOT NULL,
  backoff        jsonb NOT NULL,
  start_to_close interval NOT NULL,
  available_at   timestamptz NOT NULL,
  deadline       timestamptz,
  worker_id      text,
  last_error     jsonb,
  PRIMARY KEY (run_id, command_id)
);

CREATE TABLE timers (
  run_id     uuid NOT NULL REFERENCES runs(id),
  command_id bigint NOT NULL,
  fire_at    timestamptz NOT NULL,
  PRIMARY KEY (run_id, command_id)
);

CREATE INDEX ON workflow_tasks (queue, available_at);
CREATE INDEX ON step_tasks (queue, available_at);
CREATE INDEX ON timers (fire_at);

-- +goose Down
DROP TABLE timers, step_tasks, workflow_tasks, events, runs;
