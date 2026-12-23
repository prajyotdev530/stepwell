# Stepwell

A durable workflow engine in Go on PostgreSQL. Stepwell runs multi-step jobs that survive
crashes: if a worker dies at step 4 of 7, another worker carries on at step 4, and steps 1 to 3
are not run again.

You write a workflow as an ordinary Go function. Stepwell saves each step's result and rebuilds
the function by replaying those results. It was built to understand how
[Temporal](https://temporal.io) works, and it follows the same replay idea.

```go
hold, err := sw.Execute[Hold](ctx, "reserve_funds", app).Get()
if err != nil {
    return Decision{}, saga.Rollback(err)
}
```

The full example is [examples/loan/loan.go](examples/loan/loan.go).

## See it survive a crash

You need Docker.

```
make demo
```

This starts PostgreSQL, two servers, two workers and a fake bank. It approves a loan, waits until
the bank has paid but not yet replied, then kills that worker and a server. The other worker takes
over, repeats the call with the same key, and the bank makes one payout. The dashboard link is
printed at the end.

## What it guarantees

| Stepwell promises | It does not promise |
| --- | --- |
| A workflow is saved once its start is acknowledged | That it survives losing the PostgreSQL disk |
| Each step has at most one recorded outcome | That a step's code runs only once |
| A finished step is never run again | That an outside call isn't repeated if a worker dies before reporting |
| A slow worker that lost its claim can't overwrite newer work | That the slow worker stops at once |
| Timers never fire early | That they fire at the exact moment |

Each step gets an idempotency key, `sw.IdempotencyKey(ctx)`, that stays the same across retries. A
service that ignores repeated keys acts once even when it is called twice. A service that doesn't
accept such keys can still see duplicates, and no workflow engine can fix that alone.

## How it works

- **Replay.** Each step, sleep and signal wait gets a number in the order the code asks for it. On
  every wake-up the function runs from the top, and saved results are returned at once. If the code
  no longer matches the history, the run is marked `blocked` until fixed code is deployed.
- **One transaction.** An event and the task that follows from it are saved together, so no crash
  can leave one without the other.
- **Leases and claims.** A worker holds a task for a limited time, on the database's clock, and
  renews it with heartbeats. Every claim raises a number, and a report with an old number is refused.
- **Nothing in memory.** Servers and workers can be killed at any time. Workers call the server and
  never need the database password.

Workflow code must make the same choices on every run: no network calls, `time.Now()`, random
numbers, `go` statements or loops over maps. Put those in steps, or use `sw.Now` and `sw.NewID`.

## The crash test

`make crashtest` runs 10,000 loans while it kills workers, servers and PostgreSQL, freezes workers
for 45 seconds, and slows or cuts network links. It then compares the database with the bank's own
log.

In the last full run, 10,000 loans finished in 6m12s through 116 faults. None were lost, and each of
the 8,161 paid loans was paid once. Steps held by killed workers were picked up after 31.1 seconds
at the slowest, with a 30-second lease. The rules and counts are in
[crashtest/report.md](crashtest/report.md).

The test was itself tested by breaking Stepwell on purpose. With the claim check removed, 6 of 1,500
loans got stuck. With events and tasks saved in separate transactions, 44 did. It failed both times.

## Speed

On an Apple M1 laptop that also ran PostgreSQL in Docker: 568 steps a second, and 99% of steps
claimed within 82 ms at 242 steps a second. The setup is in [bench/results.md](bench/results.md).

## Commands

| Command | What it does |
| --- | --- |
| `make check` | Lint, tests and race detector (needs Docker) |
| `make demo` | The crash demo above |
| `make crashtest` | 10,000 loans; add `ARGS=-short` for the version CI runs |
| `make bench` | Measures speed and writes `bench/results.md` |
| `make web`, `make generate` | Rebuild the dashboard, the SQL code and the API code |

To run a server yourself, set `STEPWELL_DATABASE_URL` and `STEPWELL_TOKEN`, then run
`stepwell server`. It listens on `127.0.0.1:8233`, or on `STEPWELL_LISTEN`. `stepwell` on its own
lists the commands to start, inspect, signal and cancel a workflow.

## Known limits

- PostgreSQL is a single point of failure. While it is down, work pauses.
- A history can hold 10,000 events. A run that reaches the limit is failed without running its undo
  steps. A server logs a warning at 5,000.
- Inputs and results can be 256 KB.
- Every wake-up replays the whole history, so long workflows get slower.
- Access is one shared token over plain HTTP. Don't put the server on a public network.
- There are no child workflows, cron schedules, multiple tenants or SDKs in other languages.
