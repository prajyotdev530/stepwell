#!/bin/sh
# Kills a server and a worker in the middle of a loan payout and shows that one payout is made.
set -eu
cd "$(dirname "$0")"
compose() { docker compose --progress quiet "$@"; }
stepwell() { compose exec -T server-2 stepwell "$@"; }
say() { printf '\n== %s\n' "$*"; }

say "Starting PostgreSQL, two servers, two workers and a fake bank"
docker build -q -t stepwell-demo ../.. >/dev/null
compose up -d --wait

loan="loan-$(date +%s)"
say "Applying for $loan and approving it"
stepwell start -type loan_approval.v1 -queue loans -id "$loan" \
  "{\"id\":\"$loan\",\"customer\":\"Asha Rao\",\"account\":\"ACC-1\",\"amount\":250000}"
stepwell signal -signal-id approval-1 "$loan" approval '{"approved":true,"by":"demo"}'

worker=""
tries=0
while [ -z "$worker" ]; do
  tries=$((tries + 1))
  [ "$tries" -lt 100 ] || { echo "the payout never started"; stepwell inspect "$loan"; exit 1; }
  sleep 0.2
  worker=$(stepwell inspect "$loan" | sed -n 's/^now: pay_out attempt 1 on //p')
done
sleep 1
say "The bank has paid, but its reply is still on the way. Killing $worker and server-1"
compose kill -s KILL "$worker" server-1

say "Waiting for the other worker to take over when the 10-second lease runs out"
tries=0
until stepwell inspect "$loan" | grep -q WorkflowCompleted; do
  tries=$((tries + 1))
  [ "$tries" -lt 60 ] || { echo "the loan did not finish"; stepwell inspect "$loan"; exit 1; }
  sleep 1
done
stepwell inspect "$loan"

say "What the bank saw"
compose logs --no-log-prefix bank | grep "application=$loan" | sed 's/.*op=/op=/'
payouts=$(compose logs --no-log-prefix bank | grep "application=$loan" | grep -c 'outcome="paid')
say "Payouts made: $payouts"
[ "$payouts" -eq 1 ]
echo "Dashboard: http://127.0.0.1:8234/#token=demo-token (server-2, the one still running)"
echo "Stop everything with: docker compose -p stepwell-demo down -v"
