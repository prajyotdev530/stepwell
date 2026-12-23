// Command loan runs the demo's worker or its fake bank.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/prajyotdev530/stepwell/examples/loan"
	sw "github.com/prajyotdev530/stepwell/sdk"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) != 2 || (os.Args[1] != "worker" && os.Args[1] != "bank") {
		fmt.Fprintln(os.Stderr, "usage: loan worker|bank")
		os.Exit(2)
	}
	if os.Args[1] == "worker" {
		id, _ := os.Hostname()
		client := sw.NewClient(os.Getenv("STEPWELL_TOKEN"), strings.Split(os.Getenv("STEPWELL_SERVER"), ",")...)
		w := sw.NewWorker(client, loan.Queue, id)
		loan.Register(w, os.Getenv("BANK_URL"))
		slog.Info("worker ready", "worker_id", id)
		w.Run(ctx)
		return
	}
	bank := loan.NewBank(func(op, key, app, outcome string) {
		slog.Info("bank call", "op", op, "application", app, "key", key, "outcome", outcome)
	})
	bank.ReplyDelay, _ = time.ParseDuration(os.Getenv("BANK_REPLY_DELAY"))
	srv := &http.Server{Addr: ":8080", Handler: bank, ReadHeaderTimeout: 5 * time.Second}
	go func() { <-ctx.Done(); _ = srv.Close() }()
	slog.Info("bank ready")
	_ = srv.ListenAndServe()
}
