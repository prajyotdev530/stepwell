package main

import (
	"context"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/prajyotdev530/stepwell/examples/loan"
	sw "github.com/prajyotdev530/stepwell/sdk"
)

func work(id string) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	w := sw.NewWorker(sw.NewClient(os.Getenv("STEPWELL_TOKEN"), strings.Split(os.Getenv("STEPWELL_SERVER"), ",")...), loan.Queue, id)
	loan.Register(w, os.Getenv("BANK_URL"))
	w.Run(ctx)
}
