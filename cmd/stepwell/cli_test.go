package main

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/prajyotdev530/stepwell/internal/engine"
	"github.com/prajyotdev530/stepwell/internal/server"
	"github.com/prajyotdev530/stepwell/internal/testdb"
)

// R15
func TestCommandLine(t *testing.T) {
	srv := httptest.NewServer(server.New(engine.New(testdb.New(t), engine.DefaultSettings(), slog.Default()), "t"))
	defer srv.Close()
	t.Setenv("STEPWELL_TOKEN", "t")
	t.Setenv("STEPWELL_SERVER", srv.URL)
	stepwell := func(args ...string) string {
		t.Helper()
		r, w, _ := os.Pipe()
		out := os.Stdout
		os.Stdout = w
		err := run(context.Background(), args)
		os.Stdout = out
		w.Close()
		text, _ := io.ReadAll(r)
		if err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		return string(text)
	}
	stepwell("start", "-type", "x.v1", "-queue", "q", "-id", "one", `{"n":1}`)
	stepwell("signal", "-signal-id", "s1", "one", "approval", `true`)
	stepwell("signal", "-signal-id", "s1", "one", "approval", `true`)
	stepwell("cancel", "one")
	got := stepwell("inspect", "one")
	if strings.Count(got, "SignalReceived") != 1 || strings.Count(got, "CancelRequested") != 1 || !strings.Contains(got, "running") {
		t.Fatalf("inspect printed:\n%s", got)
	}
	if err := run(context.Background(), []string{"inspect", "missing"}); err == nil {
		t.Fatal("inspecting a missing run succeeded")
	}
}
