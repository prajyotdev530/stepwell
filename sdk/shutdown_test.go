package sw

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prajyotdev530/stepwell/internal/engine"
	"github.com/prajyotdev530/stepwell/internal/history"
	"github.com/prajyotdev530/stepwell/internal/server"
)

// R14 and R17: a worker is asked to stop with one short and one long step in progress. The
// short one is finished, the long one is handed over, and no lease runs out.
func TestCleanShutdownLeavesNoExpiredLeases(t *testing.T) {
	s := newSystem(t, engine.DefaultSettings())
	metrics := httptest.NewServer(server.New(s.engine, "secret"))
	defer metrics.Close()
	var wg sync.WaitGroup
	wg.Add(2)
	register := func(first bool) func(*Worker) {
		return func(w *Worker) {
			w.grace = 500 * time.Millisecond
			RegisterWorkflow(w, "one", one(Retry(RetryPolicy{MaxAttempts: 1})))
			RegisterStep(w, "step", func(ctx context.Context, n int) (int, error) {
				if first {
					wg.Done()
					select {
					case <-ctx.Done():
						return 0, ctx.Err()
					case <-time.After(time.Duration(n) * time.Millisecond):
					}
				}
				return n, nil
			})
		}
	}
	old := NewWorker(s.client, "q", "old")
	register(true)(old)
	ctx, stop := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() { defer close(stopped); old.Run(ctx) }()
	s.start("short", "one", 200)
	s.start("long", "one", 60_000)
	wg.Wait()
	stop()
	<-stopped
	s.worker("new", register(false))
	s.finish("short", "completed")
	s.finish("long", "completed")
	if o := s.outcome("short"); o.WorkerID != "old" || o.Attempt != 1 {
		t.Errorf("short step: %+v", o)
	}
	if o := s.outcome("long"); o.WorkerID != "new" || o.Attempt != 2 || s.count("long", history.StepFailed) != 0 {
		t.Errorf("long step: %+v", o)
	}

	req, _ := http.NewRequest(http.MethodGet, metrics.URL+"/metrics", nil)
	req.Header.Set("Authorization", "Bearer secret")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	page, _ := io.ReadAll(res.Body)
	for _, want := range []string{`stepwell_expired_leases_total{kind="step"} 0`, `stepwell_expired_leases_total{kind="workflow"} 0`,
		`stepwell_queue_delay_seconds_count{kind="step"} 3`, `stepwell_step_seconds_count{step="step"} 2`, `stepwell_step_retries_total 0`} {
		if !strings.Contains(string(page), want) {
			t.Errorf("/metrics lacks %s", want)
		}
	}
}
