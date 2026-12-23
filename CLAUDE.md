# Stepwell

Durable workflow engine in Go on PostgreSQL. Source of truth: `Stepwell PRD a durable workflow engine in Go.pdf`.

## Rules
- Milestone order: tests, code, `make check`, commit. No features, settings, interfaces or libraries the PRD doesn't name.
- Never skip or loosen a test. Same test failing after three different fixes: stop and report.
- Never write a performance number that wasn't measured in this repo.
- Say "each outcome is recorded once"; never "exactly-once execution".
- Lock order: `runs` first, then task rows. Claims and heartbeats touch one task table only.
- State change and task rows always share one transaction. All lease times use the database clock.
- Only documents: README.md, this file, the PRD.

## Commands
- `make check` lint + tests + race detector (needs Docker) · `make generate` sqlc + buf
- `make demo` · `make crashtest` (`ARGS=-short` for CI) · `make bench`

## Tracker
All milestones are done. Left to the owner: demo video, interview preparation, resume line.
- [x] M1 replay core: schema, start (R1), replay (R2), parallel + first (R3), mismatch (R12), kill after each event
- [x] M2 many workers: API, leases + claims (R5, R6), retries + time limits (R4, R7), small crash test
- [x] M3 full workflows: timers (R8), signals (R9), cancel (R10), undo (R11), loan demo, CLI (R15)
- [x] M4 proof: full crash test (R16), dashboard (R13), metrics (R14), clean shutdown (R17), bench, README
