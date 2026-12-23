# Benchmark results

Written by `make bench` on 23 December 2026.

| Measurement | Target | Result |
| --- | --- | --- |
| Throughput | 500 steps a second | 568 steps a second |
| Start delay at 242 steps a second, 99% of steps | under 200 ms | 82 ms |
| Start delay at 242 steps a second, half of steps | none set | 18 ms |

- Machine: Apple M1, 8 cores, darwin/arm64. PostgreSQL 17.12 in Docker with default settings.
- One server process, and 4 workers sharing a second process, on the same machine as PostgreSQL.
- Each workflow runs 5 steps one after another, and a step only adds one to a number.
- Throughput: 400 workflows kept open, steps finished in 20s after a 5s warm-up.
- Delay: from the step being saved to a worker claiming it, both on the database clock.
  It leaves out the claim's trip back to the worker.
