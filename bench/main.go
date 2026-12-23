// Command bench measures step throughput and start delay against a real server and PostgreSQL,
// all on this machine, and writes bench/results.md.
package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	"github.com/prajyotdev530/stepwell/gen/stepwell/v1/stepwellv1connect"
	sw "github.com/prajyotdev530/stepwell/sdk"
)

const (
	target    = 500 // steps a second, from the PRD
	steps     = 5   // steps in each workflow, one after another
	open      = 400 // workflows in progress during the throughput run
	workers   = 4
	warmUp    = 5 * time.Second
	measured  = 20 * time.Second
	address   = "127.0.0.1:8239"
	benchFile = "bench/results.md"
)

func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}

func flow(ctx sw.Context, n int) (int, error) {
	for range steps {
		var err error
		if n, err = sw.Execute[int](ctx, "add", n).Get(); err != nil {
			return 0, err
		}
	}
	return n, nil
}

type bench struct {
	pool   *pgxpool.Pool
	client stepwellv1connect.StepwellServiceClient
	next   int
}

func run(ctx context.Context) error {
	pg, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{Started: true, ContainerRequest: testcontainers.ContainerRequest{
		Image: "postgres:17-alpine", Env: map[string]string{"POSTGRES_PASSWORD": "bench"}, ExposedPorts: []string{"5432/tcp"},
		WaitingFor: wait.ForLog("ready to accept connections").WithOccurrence(2),
	}})
	if err != nil {
		return err
	}
	defer func() { _ = pg.Terminate(ctx) }()
	host, err := pg.Endpoint(ctx, "")
	if err != nil {
		return err
	}
	url := "postgres://postgres:bench@" + host + "/postgres?sslmode=disable"
	b := &bench{client: sw.NewClient("bench", "http://"+address)}
	if b.pool, err = pgxpool.New(ctx, url); err != nil {
		return err
	}
	defer b.pool.Close()

	server := exec.Command("bin/stepwell", "server")
	server.Env = append(os.Environ(), "STEPWELL_TOKEN=bench", "STEPWELL_LISTEN="+address, "STEPWELL_DATABASE_URL="+url)
	server.Stderr = os.Stderr
	if err := server.Start(); err != nil {
		return err
	}
	defer func() { _ = server.Process.Signal(os.Interrupt); _ = server.Wait() }()
	for range 100 {
		if _, err = b.client.ListRuns(ctx, &pb.ListRunsRequest{Limit: 1}); err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		return err
	}
	working, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { stop(); wg.Wait() }()
	for i := range workers {
		w := sw.NewWorker(sw.NewClient("bench", "http://"+address), "bench", fmt.Sprintf("bench-%d", i))
		w.MaxSteps, w.MaxWorkflows = 32, 16
		sw.RegisterWorkflow(w, "bench.v1", flow)
		sw.RegisterStep(w, "add", func(_ context.Context, n int) (int, error) { return n + 1, nil })
		wg.Go(func() { w.Run(working) })
	}

	throughput, err := b.throughput(ctx)
	if err != nil {
		return err
	}
	if err := b.idle(ctx); err != nil {
		return err
	}
	rate := min(target, throughput) / 2
	p50, p99, steady, err := b.delay(ctx, rate)
	if err != nil {
		return err
	}
	var version string
	if err := b.pool.QueryRow(ctx, `SHOW server_version`).Scan(&version); err != nil {
		return err
	}
	text := fmt.Sprintf(`# Benchmark results

Written by `+"`make bench`"+` on %s.

| Measurement | Target | Result |
| --- | --- | --- |
| Throughput | %d steps a second | %.0f steps a second |
| Start delay at %.0f steps a second, 99%% of steps | under 200 ms | %.0f ms |
| Start delay at %.0f steps a second, half of steps | none set | %.0f ms |

- Machine: %s, %d cores, %s/%s. PostgreSQL %s in Docker with default settings.
- One server process, and %d workers sharing a second process, on the same machine as PostgreSQL.
- Each workflow runs %d steps one after another, and a step only adds one to a number.
- Throughput: %d workflows kept open, steps finished in %v after a %v warm-up.
- Delay: from the step being saved to a worker claiming it, both on the database clock.
  It leaves out the claim's trip back to the worker.
`, time.Now().Format("2 January 2006"), target, throughput, steady, p99, steady, p50,
		cpu(), runtime.NumCPU(), runtime.GOOS, runtime.GOARCH, version, workers, steps, open, measured, warmUp)
	fmt.Print(text)
	return os.WriteFile(benchFile, []byte(text), 0o644) //nolint:gosec // a public report
}

func (b *bench) start(ctx context.Context) error {
	b.next++
	_, err := b.client.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowId: fmt.Sprintf("bench-%d", b.next), Type: "bench.v1", Queue: "bench", Input: "0"})
	return err
}

func (b *bench) throughput(ctx context.Context) (float64, error) {
	began := time.Now()
	for time.Since(began) < warmUp+measured {
		var running int
		if err := b.pool.QueryRow(ctx, `SELECT count(*) FROM workflow_tasks`).Scan(&running); err != nil {
			return 0, err
		}
		for ; running < open; running++ {
			if err := b.start(ctx); err != nil {
				return 0, err
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	var done int
	err := b.pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE type = 'StepCompleted' AND created_at > now() - $1::interval`, measured).Scan(&done)
	return float64(done) / measured.Seconds(), err
}

func (b *bench) idle(ctx context.Context) error {
	for {
		var running int
		if err := b.pool.QueryRow(ctx, `SELECT count(*) FROM workflow_tasks`).Scan(&running); err != nil || running == 0 {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// delay starts workflows at a steady rate and returns the median and 99th percentile delay in
// milliseconds, with the step rate that was really reached.
func (b *bench) delay(ctx context.Context, rate float64) (p50, p99, steady float64, err error) {
	tick := time.NewTicker(time.Duration(float64(time.Second) * steps / rate))
	defer tick.Stop()
	for began := time.Now(); time.Since(began) < warmUp+measured; <-tick.C {
		if err := b.start(ctx); err != nil {
			return 0, 0, 0, err
		}
	}
	err = b.pool.QueryRow(ctx, `
		SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY ms), percentile_cont(0.99) WITHIN GROUP (ORDER BY ms), count(*)
		FROM (SELECT extract(epoch FROM (c.payload->>'claimed_at')::timestamptz - s.created_at)::float8 * 1000 AS ms
		      FROM events s JOIN events c ON c.run_id = s.run_id AND c.command_id = s.command_id AND c.type = 'StepCompleted'
		      WHERE s.type = 'StepScheduled' AND c.created_at > now() - $1::interval) d`, measured).Scan(&p50, &p99, &steady)
	return p50, p99, steady / measured.Seconds(), err
}

func cpu() string {
	if out, err := exec.Command("sysctl", "-n", "machdep.cpu.brand_string").Output(); err == nil {
		return strings.TrimSpace(string(out))
	}
	info, _ := os.ReadFile("/proc/cpuinfo")
	for line := range strings.Lines(string(info)) {
		if name, ok := strings.CutPrefix(line, "model name"); ok {
			return strings.TrimSpace(strings.TrimLeft(name, "\t :"))
		}
	}
	return "unknown CPU"
}
