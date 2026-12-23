package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"time"

	toxiproxy "github.com/Shopify/toxiproxy/v2"
	"github.com/moby/moby/client"
	"github.com/rs/zerolog"
	"github.com/testcontainers/testcontainers-go"
)

// link is a network connection that can be slowed down or cut.
type link struct {
	mu    sync.Mutex
	proxy *toxiproxy.Proxy
}

func newLink(name, upstream string) (*link, string, error) {
	port, err := freePort()
	if err != nil {
		return nil, "", err
	}
	listen := fmt.Sprintf("127.0.0.1:%d", port)
	api := toxiproxy.NewServer(toxiproxy.NewMetricsContainer(nil), zerolog.Nop())
	l := &link{proxy: toxiproxy.NewProxy(api, name, listen, upstream)}
	return l, listen, l.proxy.Start()
}

func (l *link) slow(d time.Duration) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, err := l.proxy.Toxics.AddToxicJson(strings.NewReader(`{"name":"slow","type":"latency","attributes":{"latency":150,"jitter":100}}`)); err != nil {
		return err
	}
	time.Sleep(d)
	return l.proxy.Toxics.RemoveToxic(context.Background(), "slow")
}

func (l *link) cut(d time.Duration) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.proxy.Stop()
	time.Sleep(d)
	return l.proxy.Start()
}

func (h *harness) breakThings(ctx context.Context) {
	rng := rand.New(rand.NewPCG(h.seed, 0)) //nolint:gosec // repeatable on purpose
	var wg sync.WaitGroup
	defer wg.Wait()
	do := func(name string, fault func() error) {
		h.mu.Lock()
		h.faults[name]++
		h.mu.Unlock()
		wg.Go(func() {
			if err := fault(); err != nil {
				fmt.Fprintln(os.Stderr, name, "failed:", err)
			}
		})
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(h.pause/2 + time.Duration(rng.Int64N(int64(h.pause)))):
		}
		worker := h.workers[rng.IntN(len(h.workers))]
		server := h.servers[rng.IntN(len(h.servers))]
		wire := h.links[rng.IntN(len(h.links))]
		span := time.Second + time.Duration(rng.Int64N(int64(3*time.Second)))
		switch n := rng.IntN(20); {
		case n < 8:
			do("worker killed", func() error { return h.killWorker(ctx, worker) })
		case n < 11:
			do("worker frozen", func() error { worker.freeze(h.freeze); return nil })
		case n < 14:
			do("server killed", func() error { server.kill(); time.Sleep(span); return server.start() })
		case n < 16:
			do("network slowed", func() error { return wire.slow(span) })
		case n < 18:
			do("network cut", func() error { return wire.cut(span) })
		default:
			do("PostgreSQL killed", h.restartDatabase)
		}
	}
}

// restartDatabase kills PostgreSQL without letting it shut down, as a power cut would.
func (h *harness) restartDatabase() error {
	h.dbMu.Lock()
	defer h.dbMu.Unlock()
	ctx := context.Background()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = docker.Close() }()
	if _, err := docker.ContainerKill(ctx, h.db.GetContainerID(), client.ContainerKillOptions{Signal: "KILL"}); err != nil {
		return err
	}
	// Stop waits until the container is really down and resets its state for Start.
	if err := h.db.Stop(ctx, nil); err != nil {
		return err
	}
	return h.db.Start(ctx)
}

// killWorker kills a worker, starts a new one, and times how long the steps it held were stranded.
func (h *harness) killWorker(ctx context.Context, w *proc) error {
	id := w.kill()
	died := time.Now()
	if err := w.start(); err != nil {
		return err
	}
	for first := true; ctx.Err() == nil; first = false {
		var held int
		err := h.pool.QueryRow(ctx, `SELECT count(*) FROM step_tasks WHERE worker_id = $1`, id).Scan(&held)
		if err == nil && held == 0 {
			if !first {
				h.mu.Lock()
				h.recovery = append(h.recovery, time.Since(died))
				h.mu.Unlock()
			}
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return nil
}
