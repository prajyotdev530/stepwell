package main

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"syscall"
	"time"

	sw "github.com/prajyotdev530/stepwell/sdk"
)

// workflow has parallel steps, a first-to-finish choice and a step that uses both.
func workflow(ctx sw.Context, n int) (int, error) {
	a, b := sw.Execute[int](ctx, "add", n), sw.Execute[int](ctx, "add", n+1)
	first, err := sw.WaitFirst(ctx, a, b)
	if err != nil {
		return 0, err
	}
	x, err := a.Get()
	if err != nil {
		return 0, err
	}
	y, err := b.Get()
	if err != nil {
		return 0, err
	}
	return sw.Execute[int](ctx, "add", x+y+first).Get()
}

func add(_ context.Context, n int) (int, error) {
	time.Sleep(rand.N(50 * time.Millisecond)) //nolint:gosec // not a secret
	return n + 1, nil
}

func work(id string) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	w := sw.NewWorker(sw.NewClient(os.Getenv("STEPWELL_TOKEN"), os.Getenv("STEPWELL_SERVER")), "crash", id)
	sw.RegisterWorkflow(w, "crash.v1", workflow)
	sw.RegisterStep(w, "add", add)
	slog.Info("worker ready", "worker_id", id)
	w.Run(ctx)
}
