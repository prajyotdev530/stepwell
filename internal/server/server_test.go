package server

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prajyotdev530/stepwell/internal/engine"
)

func TestOnlyStaticPagesAreOpen(t *testing.T) {
	h := New(engine.New(nil, engine.DefaultSettings(), slog.Default()), "secret")
	get := func(method, path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, path, nil))
		return w
	}
	if w := get(http.MethodGet, "/"); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "<title>Stepwell</title>") {
		t.Errorf("dashboard answered %d", w.Code)
	}
	if w := get(http.MethodGet, "/metrics"); w.Code != http.StatusUnauthorized {
		t.Errorf("/metrics answered %d", w.Code)
	}
	if w := get(http.MethodPost, "/stepwell.v1.StepwellService/ListRuns"); w.Code != http.StatusUnauthorized {
		t.Errorf("ListRuns answered %d", w.Code)
	}
}
