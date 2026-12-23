// Command crashtest runs many workflows while killing and freezing the processes that run
// them, then checks that Stepwell's guarantees held.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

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
	stepLease, workflowLease time.Duration
	freeze                   time.Duration
	quiet                    time.Duration // how long nothing may happen before a run counts as stuck
}

type harness struct {
	options
	pool    *pgxpool.Pool
	client  stepwellv1connect.StepwellServiceClient
	server  *proc
	workers []*proc

	mu       sync.Mutex
	faults   map[string]int
	recovery []time.Duration
}

func run() error {
	o := options{open: 300, workers: 10, stepLease: 30 * time.Second, workflowLease: 10 * time.Second, freeze: 45 * time.Second, quiet: 2 * time.Minute}
	flag.IntVar(&o.workflows, "workflows", 10_000, "how many workflows to run")
	flag.Uint64Var(&o.seed, "seed", 1, "seed for the faults")
	short := flag.Bool("short", false, "a smaller run with short leases, for CI")
	flag.Parse()
	if *short {
		o.workflows, o.stepLease, o.workflowLease, o.freeze, o.quiet = 1500, 3*time.Second, 2*time.Second, 4500*time.Millisecond, 45*time.Second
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
	if err := h.drain(ctx); err != nil {
		return err
	}
	fmt.Printf("%d workflows in %v, faults %v, slowest recovery %v\n", o.workflows, time.Since(began).Round(time.Second), h.faults, h.slowest())
	return h.check(ctx)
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
	cleanup = append(cleanup, func() { _ = pg.Terminate(context.Background()) })
	dbURL := fmt.Sprintf("postgres://postgres:test@127.0.0.1:%d/postgres?sslmode=disable", dbPort)
	if h.pool, err = pgxpool.New(ctx, dbURL); err != nil {
		return stop, err
	}
	cleanup = append(cleanup, h.pool.Close)

	self, err := os.Executable()
	if err != nil {
		return stop, err
	}
	port, err := freePort()
	if err != nil {
		return stop, err
	}
	const token = "crashtest"
	address := fmt.Sprintf("127.0.0.1:%d", port)
	if h.server, err = newProc(dir, "server", filepath.Join(filepath.Dir(self), "stepwell"), "STEPWELL_TOKEN="+token, "STEPWELL_DATABASE_URL="+dbURL,
		"STEPWELL_LISTEN="+address, "STEPWELL_STEP_LEASE="+h.stepLease.String(), "STEPWELL_WORKFLOW_LEASE="+h.workflowLease.String()); err != nil {
		return stop, err
	}
	procs := []*proc{h.server}
	for i := range h.options.workers {
		w, err := newProc(dir, fmt.Sprintf("worker-%d", i+1), self, "STEPWELL_TOKEN="+token, "STEPWELL_SERVER=http://"+address)
		if err != nil {
			return stop, err
		}
		h.workers = append(h.workers, w)
		procs = append(procs, w)
	}
	for _, p := range procs {
		if err := p.start(); err != nil {
			return stop, err
		}
		cleanup = append(cleanup, func() { p.kill() })
	}
	h.client = sw.NewClient(token, "http://"+address)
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
	stop()
	wg.Wait()
	return nil
}

func (h *harness) start(ctx context.Context, n int) error {
	var err error
	for range 100 {
		if _, err = h.client.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowId: fmt.Sprintf("crash-%d", n), Type: "crash.v1", Queue: "crash", Input: fmt.Sprint(n)}); err == nil {
			return nil
		}
		time.Sleep(200 * time.Millisecond)
	}
	return err
}

func (h *harness) breakThings(ctx context.Context) {
	rng := rand.New(rand.NewPCG(h.seed, 0)) //nolint:gosec // repeatable on purpose
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(500*time.Millisecond + rand.N(time.Second)): //nolint:gosec // timing
		}
		w := h.workers[rng.IntN(len(h.workers))]
		if rng.IntN(3) > 0 {
			h.count("worker killed")
			wg.Go(func() { h.killWorker(ctx, w) })
		} else {
			h.count("worker frozen")
			wg.Go(func() { w.freeze(h.freeze) })
		}
	}
}

func (h *harness) count(fault string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.faults[fault]++
}

// killWorker kills a worker, starts a new one, and times how long the steps it held were stranded.
func (h *harness) killWorker(ctx context.Context, w *proc) {
	id := w.kill()
	died := time.Now()
	if err := w.start(); err != nil {
		fmt.Fprintln(os.Stderr, "restart", w.name, err)
	}
	for ctx.Err() == nil {
		var held int
		err := h.pool.QueryRow(ctx, `SELECT count(*) FROM step_tasks WHERE worker_id = $1`, id).Scan(&held)
		if err == nil && held == 0 {
			h.mu.Lock()
			h.recovery = append(h.recovery, time.Since(died))
			h.mu.Unlock()
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (h *harness) slowest() time.Duration {
	var worst time.Duration
	for _, d := range h.recovery {
		worst = max(worst, d)
	}
	return worst.Round(100 * time.Millisecond)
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

func (h *harness) check(ctx context.Context) error {
	verdicts, err := checkDatabase(ctx, h.pool, h.workflows)
	if err != nil {
		return err
	}
	replayed, err := checkReplay(ctx, h.pool)
	if err != nil {
		return err
	}
	failed := false
	for _, v := range append(verdicts, replayed) {
		mark := "ok  "
		if v.violations != 0 {
			mark, failed = "FAIL", true
		}
		fmt.Printf("%s %s", mark, v.rule)
		if v.violations != 0 {
			fmt.Printf(": %d violations %s", v.violations, v.example)
		}
		fmt.Println()
	}
	if failed {
		return errors.New("a rule was broken")
	}
	return nil
}
