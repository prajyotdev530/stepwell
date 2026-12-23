// Command crashtest runs many workflows while killing and freezing the processes that run
// them, then checks that Stepwell's guarantees held.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"maps"
	"math/rand/v2"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/prajyotdev530/stepwell/examples/loan"
	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	"github.com/prajyotdev530/stepwell/gen/stepwell/v1/stepwellv1connect"
	sw "github.com/prajyotdev530/stepwell/sdk"
)

func main() {
	if id := os.Getenv("CRASHTEST_WORKER"); id != "" {
		work(id)
		return
	}
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "crashtest:", err)
		os.Exit(1)
	}
}

type options struct {
	workflows, open, workers int
	seed                     uint64
	save                     string
	stepLease, workflowLease time.Duration
	freeze                   time.Duration
	pause                    time.Duration // average time between faults
	quiet                    time.Duration // how long nothing may happen before a run counts as stuck
}

type harness struct {
	options
	pool    *pgxpool.Pool
	client  stepwellv1connect.StepwellServiceClient
	bank    *loan.Bank
	servers []*proc
	workers []*proc
	links   []*link

	dbMu sync.Mutex
	db   testcontainers.Container

	mu       sync.Mutex
	faults   map[string]int
	recovery []time.Duration

	customers sync.WaitGroup
}

func run() error {
	o := options{open: 300, workers: 10, stepLease: 30 * time.Second, workflowLease: 10 * time.Second, freeze: 45 * time.Second, pause: 3 * time.Second, quiet: 2 * time.Minute}
	flag.IntVar(&o.workflows, "workflows", 10_000, "how many workflows to run")
	flag.Uint64Var(&o.seed, "seed", 1, "seed for the faults")
	flag.StringVar(&o.save, "report", "", "write the result to this file if every rule holds")
	short := flag.Bool("short", false, "a smaller run with short leases, for CI")
	flag.Parse()
	if *short {
		o.workflows, o.stepLease, o.workflowLease = 1500, 3*time.Second, 2*time.Second
		o.freeze, o.pause, o.quiet = 4500*time.Millisecond, 1500*time.Millisecond, 75*time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	dir, err := os.MkdirTemp("", "crashtest")
	if err != nil {
		return err
	}
	fmt.Println("process logs:", dir)
	h := &harness{options: o, faults: map[string]int{}}
	stop, err := h.startAll(ctx, dir)
	defer stop()
	if err != nil {
		return err
	}
	began := time.Now()
	if err := h.load(ctx); err != nil {
		return err
	}
	fmt.Printf("faults stopped after %v, waiting for the rest to finish\n", time.Since(began).Round(time.Second))
	if err := h.drain(ctx); err != nil {
		return err
	}
	return h.report(ctx, time.Since(began))
}

func (h *harness) startAll(ctx context.Context, dir string) (func(), error) {
	var cleanup []func()
	stop := func() {
		for i := len(cleanup) - 1; i >= 0; i-- {
			cleanup[i]()
		}
	}
	dbPort, err := freePort()
	if err != nil {
		return stop, err
	}
	pg, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Started: true,
		ContainerRequest: testcontainers.ContainerRequest{
			Image: "postgres:17-alpine", Env: map[string]string{"POSTGRES_PASSWORD": "test"},
			ExposedPorts: []string{"5432/tcp"},
			HostConfigModifier: func(c *container.HostConfig) { // a fixed port, so it survives a restart
				c.PortBindings = network.PortMap{network.MustParsePort("5432/tcp"): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: strconv.Itoa(dbPort)}}}
			},
			WaitingFor: wait.ForLog("ready to accept connections").WithOccurrence(2),
		},
	})
	if err != nil {
		return stop, err
	}
	h.db = pg
	cleanup = append(cleanup, func() { _ = pg.Terminate(context.Background()) })
	const dbURL = "postgres://postgres:test@%s/postgres?sslmode=disable"
	database := fmt.Sprintf("127.0.0.1:%d", dbPort)
	if h.pool, err = pgxpool.New(ctx, fmt.Sprintf(dbURL, database)); err != nil {
		return stop, err
	}
	cleanup = append(cleanup, h.pool.Close)

	self, err := os.Executable()
	if err != nil {
		return stop, err
	}
	h.bank = loan.NewBank(func(_, _, _, _ string) {})
	h.bank.Flakiness = 0.05
	bank := httptest.NewServer(h.bank)
	bank.Config.ErrorLog = log.New(io.Discard, "", 0) // it drops connections on purpose
	cleanup = append(cleanup, bank.Close)

	const token = "crashtest"
	var direct, proxied []string
	for i := range 2 {
		name := fmt.Sprintf("server-%d", i+1)
		port, err := freePort()
		if err != nil {
			return stop, err
		}
		address := fmt.Sprintf("127.0.0.1:%d", port)
		toDB, dbAddress, err := newLink(name+"-db", database)
		if err != nil {
			return stop, err
		}
		toServer, front, err := newLink(name, address)
		if err != nil {
			return stop, err
		}
		h.links = append(h.links, toDB, toServer)
		direct, proxied = append(direct, "http://"+address), append(proxied, "http://"+front)
		p, err := newProc(dir, name, filepath.Join(filepath.Dir(self), "stepwell"), "STEPWELL_TOKEN="+token, "STEPWELL_DATABASE_URL="+fmt.Sprintf(dbURL, dbAddress),
			"STEPWELL_LISTEN="+address, "STEPWELL_STEP_LEASE="+h.stepLease.String(), "STEPWELL_WORKFLOW_LEASE="+h.workflowLease.String())
		if err != nil {
			return stop, err
		}
		h.servers = append(h.servers, p)
	}
	for i := range h.options.workers {
		w, err := newProc(dir, fmt.Sprintf("worker-%d", i+1), self, "STEPWELL_TOKEN="+token, "STEPWELL_SERVER="+strings.Join(proxied, ","), "BANK_URL="+bank.URL)
		if err != nil {
			return stop, err
		}
		h.workers = append(h.workers, w)
	}
	for _, p := range append(h.servers[:2:2], h.workers...) {
		if err := p.start(); err != nil {
			return stop, err
		}
		cleanup = append(cleanup, func() { p.kill() })
	}
	h.client = sw.NewClient(token, direct...)
	for range 100 {
		if _, err = h.client.ListRuns(ctx, &pb.ListRunsRequest{Limit: 1}); err == nil {
			return stop, nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return stop, fmt.Errorf("server did not start: %w", err)
}

// load starts every workflow, never more than h.open at once, while faults go on around it.
func (h *harness) load(ctx context.Context) error {
	faults, stop := context.WithCancel(ctx)
	defer stop()
	var wg sync.WaitGroup
	wg.Go(func() { h.breakThings(faults) })
	for n := 0; n < h.workflows; {
		var open int
		if err := h.pool.QueryRow(ctx, `SELECT count(*) FROM workflow_tasks`).Scan(&open); err != nil {
			open = h.open
		}
		for ; open < h.open && n < h.workflows; open++ {
			if err := h.start(ctx, n); err != nil {
				return err
			}
			n++
		}
		time.Sleep(50 * time.Millisecond)
	}
	h.customers.Wait()
	stop()
	wg.Wait()
	return nil
}

// start applies for loan n and decides, from the seed, what else happens to it.
func (h *harness) start(ctx context.Context, n int) error {
	rng := rand.New(rand.NewPCG(h.seed, uint64(n)+1)) //nolint:gosec // repeatable on purpose
	app := loan.Application{ID: fmt.Sprintf("loan-%d", n), Customer: fmt.Sprintf("Customer %d", n), Account: "open", Amount: 1000 + rng.Int64N(9000)}
	if rng.IntN(10) == 0 {
		app.Account = loan.ClosedAccount
	}
	input, err := json.Marshal(app)
	if err != nil {
		return err
	}
	err = insist(ctx, func() error {
		_, err := h.client.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowId: app.ID, Type: loan.Workflow, Queue: loan.Queue, Input: string(input)})
		return err
	})
	if err != nil {
		return err
	}
	wait, declined, cancelled, sends := time.Duration(rng.Int64N(int64(2*time.Second))), rng.IntN(20) == 0, rng.IntN(20) == 0, 1+rng.IntN(2)
	h.customers.Go(func() {
		time.Sleep(wait)
		answer := fmt.Sprintf(`{"approved":%t,"by":"crashtest"}`, !declined)
		for range sends { // the same signal ID, so it must count once
			err := insist(ctx, func() error {
				_, err := h.client.SignalWorkflow(ctx, &pb.SignalWorkflowRequest{WorkflowId: app.ID, Name: "approval", SignalId: "decision", Payload: answer})
				return err
			})
			if err != nil {
				fmt.Fprintln(os.Stderr, "approve", app.ID, err)
			}
		}
		if cancelled {
			_ = insist(ctx, func() error { // the loan may have finished first
				_, err := h.client.CancelWorkflow(ctx, &pb.CancelWorkflowRequest{WorkflowId: app.ID})
				return err
			})
		}
	})
	return nil
}

// insist repeats a call while the servers can't be reached.
func insist(ctx context.Context, call func() error) error {
	for {
		err := call()
		if code := connect.CodeOf(err); err == nil || (code != connect.CodeUnavailable && code != connect.CodeDeadlineExceeded) || ctx.Err() != nil {
			return err
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// drain waits until every run is closed, or until nothing has happened for h.quiet.
func (h *harness) drain(ctx context.Context) error {
	last, since := int64(-1), time.Now()
	for time.Since(since) < h.quiet {
		var open, events int64
		if err := h.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM runs WHERE closed_at IS NULL), (SELECT count(*) FROM events)`).Scan(&open, &events); err != nil {
			return err
		}
		if open == 0 {
			return nil
		}
		if events != last {
			last, since = events, time.Now()
		}
		time.Sleep(200 * time.Millisecond)
	}
	return nil // the first rule reports what is stuck
}

func (h *harness) report(ctx context.Context, took time.Duration) error {
	verdicts, err := checkDatabase(ctx, h.pool, h.workflows)
	if err != nil {
		return err
	}
	replayed, err := checkReplay(ctx, h.pool)
	if err != nil {
		return err
	}
	bank, err := checkBank(ctx, h.pool, h.bank.Ledger())
	if err != nil {
		return err
	}
	var out strings.Builder
	fmt.Fprintf(&out, "%d loans in %v, seed %d, %d workers, 2 servers, %v step lease\n\n", h.workflows, took.Round(time.Second), h.seed, len(h.workers), h.stepLease)
	for _, name := range slices.Sorted(maps.Keys(h.faults)) {
		fmt.Fprintf(&out, "- %s: %d\n", name, h.faults[name])
	}
	statuses, err := h.count(ctx, `SELECT coalesce(result->>'status', status), count(*) FROM runs GROUP BY 1 ORDER BY 1`)
	if err != nil {
		return err
	}
	retried, err := h.count(ctx, `SELECT 'finished steps that needed another attempt', count(*) FROM events WHERE type = 'StepCompleted' AND (payload->>'attempt')::int > 1`)
	if err != nil {
		return err
	}
	fmt.Fprintf(&out, "\nLoans: %s. %s.\n", statuses, retried)
	if n := len(h.recovery); n > 0 {
		slices.Sort(h.recovery)
		fmt.Fprintf(&out, "Killed workers holding steps: %d. Their steps were picked up after %v (median) and %v (slowest).\n",
			n, h.recovery[n/2].Round(100*time.Millisecond), h.recovery[n-1].Round(100*time.Millisecond))
	}
	fmt.Fprintln(&out)
	broken := false
	for _, v := range slices.Concat(verdicts, []verdict{replayed}, bank) {
		if v.violations == 0 {
			fmt.Fprintf(&out, "- ok: %s\n", v.rule)
			continue
		}
		broken = true
		fmt.Fprintf(&out, "- BROKEN: %s: %d violations %s\n", v.rule, v.violations, v.example)
	}
	fmt.Print(out.String())
	if broken {
		return errors.New("a rule was broken")
	}
	if h.save != "" {
		text := "# Crash test report\n\nWritten by `make crashtest`.\n\n" + out.String()
		return os.WriteFile(h.save, []byte(text), 0o644) //nolint:gosec // a public report
	}
	return nil
}

func (h *harness) count(ctx context.Context, query string) (string, error) {
	rows, err := h.pool.Query(ctx, query)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var parts []string
	for rows.Next() {
		var what string
		var n int
		if err := rows.Scan(&what, &n); err != nil {
			return "", err
		}
		parts = append(parts, fmt.Sprintf("%s %d", what, n))
	}
	return strings.Join(parts, ", "), rows.Err()
}
