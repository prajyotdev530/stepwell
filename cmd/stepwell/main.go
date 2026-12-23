// Command stepwell is the Stepwell server and its command line tool.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prajyotdev530/stepwell/internal/engine"
	"github.com/prajyotdev530/stepwell/internal/server"
	"github.com/prajyotdev530/stepwell/internal/store"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "stepwell:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 1 && args[0] == "server" {
		return serve(ctx)
	}
	if len(args) == 0 {
		return errors.New(usage)
	}
	return command(ctx, args[0], args[1:])
}

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func settings() (engine.Settings, error) {
	set := engine.DefaultSettings()
	for name, field := range map[string]*time.Duration{
		"STEPWELL_STEP_LEASE":     &set.StepLease,
		"STEPWELL_WORKFLOW_LEASE": &set.WorkflowLease,
	} {
		v, err := time.ParseDuration(env(name, field.String()))
		if err != nil {
			return set, fmt.Errorf("%s: %w", name, err)
		}
		*field = v
	}
	return set, nil
}

func serve(ctx context.Context) error {
	token := os.Getenv("STEPWELL_TOKEN")
	if token == "" {
		return errors.New("STEPWELL_TOKEN is not set")
	}
	set, err := settings()
	if err != nil {
		return err
	}
	pool, err := pgxpool.New(ctx, os.Getenv("STEPWELL_DATABASE_URL"))
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	e := engine.New(pool, set, slog.Default())
	srv := &http.Server{Addr: env("STEPWELL_LISTEN", "127.0.0.1:8233"), Handler: server.New(e, token), ReadHeaderTimeout: 5 * time.Second}
	loops := make(chan struct{})
	go func() {
		defer close(loops)
		e.Run(ctx)
	}()
	failed := make(chan error, 1)
	go func() { failed <- srv.ListenAndServe() }()
	slog.Info("server ready", "address", srv.Addr)
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	// Let calls in progress finish, so a claim is not handed out and then lost.
	bye, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	err = srv.Shutdown(bye)
	<-loops
	return err
}
