# Crash test report

Written by `make crashtest`.

10000 loans in 6m12s, seed 1, 10 workers, 2 servers, 30s step lease

- PostgreSQL killed: 12
- network cut: 9
- network slowed: 12
- server killed: 16
- worker frozen: 20
- worker killed: 47

Loans: cancelled 471, declined 455, failed 913, paid 8161. finished steps that needed another attempt 613.
Killed workers holding steps: 8. Their steps were picked up after 30.1s (median) and 31.1s (slowest).

- ok: every acknowledged start was saved
- ok: every started workflow reached a final state
- ok: no step is scheduled twice or has two outcomes, and completed workflows have one outcome per step
- ok: event numbers have no gaps
- ok: no tasks or timers remain for closed workflows
- ok: replaying every history gives the same commands
- ok: the bank paid every loan marked paid exactly once, and no other loan
- ok: every failed payout released its funds exactly once
- ok: no funds stay reserved for a loan that was not paid
