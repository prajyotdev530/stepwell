package loan

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	"github.com/prajyotdev530/stepwell/gen/stepwell/v1/stepwellv1connect"
	"github.com/prajyotdev530/stepwell/internal/engine"
	"github.com/prajyotdev530/stepwell/internal/server"
	"github.com/prajyotdev530/stepwell/internal/testdb"
	sw "github.com/prajyotdev530/stepwell/sdk"
)

type world struct {
	t      *testing.T
	bank   *Bank
	client stepwellv1connect.StepwellServiceClient
}

func newWorld(t *testing.T, prepare func(*Bank)) *world {
	t.Parallel()
	e := engine.New(testdb.New(t), engine.DefaultSettings(), slog.New(slog.DiscardHandler))
	bank := NewBank(func(_, _, _, _ string) {})
	prepare(bank)
	bankSrv, srv := httptest.NewServer(bank), httptest.NewServer(server.New(e, "t"))
	client := sw.NewClient("t", srv.URL)
	w := sw.NewWorker(client, Queue, "w")
	Register(w, bankSrv.URL)
	ctx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { e.Run(ctx) })
	wg.Go(func() { w.Run(ctx) })
	t.Cleanup(func() { stop(); wg.Wait(); srv.Close(); bankSrv.Close() })
	return &world{t, bank, client}
}

func (w *world) apply(app Application) {
	w.t.Helper()
	raw, _ := json.Marshal(app)
	if _, err := w.client.StartWorkflow(context.Background(), &pb.StartWorkflowRequest{WorkflowId: app.ID, Type: Workflow, Queue: Queue, Input: string(raw)}); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) approve(id string, yes bool) {
	w.t.Helper()
	raw, _ := json.Marshal(Approval{Approved: yes, By: "test"})
	if _, err := w.client.SignalWorkflow(context.Background(), &pb.SignalWorkflowRequest{WorkflowId: id, Name: "approval", SignalId: "a1", Payload: string(raw)}); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) closed(id string) (*pb.Run, Decision) {
	w.t.Helper()
	for range 3000 {
		res, err := w.client.GetRun(context.Background(), &pb.GetRunRequest{WorkflowId: id})
		if err != nil {
			w.t.Fatal(err)
		}
		if res.Run.ClosedAt != nil {
			var d Decision
			_ = json.Unmarshal([]byte(res.Run.Result), &d)
			return res.Run, d
		}
		time.Sleep(10 * time.Millisecond)
	}
	w.t.Fatalf("%s did not finish", id)
	return nil, Decision{}
}

func TestApprovedLoanIsPaidOnce(t *testing.T) {
	w := newWorld(t, func(b *Bank) { b.Flakiness = 0.3 })
	w.apply(Application{ID: "A", Customer: "Asha", Account: "1", Amount: 100})
	w.approve("A", true)
	run, d := w.closed("A")
	if rec := w.bank.Ledger()["A"]; d.Status != "paid" || rec.Payments != 1 || rec.Releases != 0 {
		t.Fatalf("%s %+v, bank %+v", run.Status, d, rec)
	}
}

func TestDeclinedLoanNeverTouchesTheBank(t *testing.T) {
	w := newWorld(t, func(*Bank) {})
	w.apply(Application{ID: "D", Customer: "Dev", Account: "1", Amount: 100})
	w.approve("D", false)
	if _, d := w.closed("D"); d.Status != "declined" || len(w.bank.Ledger()) != 0 {
		t.Fatalf("%+v, bank %+v", d, w.bank.Ledger())
	}
}

// R11
func TestFailedPayoutReleasesTheFunds(t *testing.T) {
	w := newWorld(t, func(*Bank) {})
	w.apply(Application{ID: "F", Customer: "Farah", Account: ClosedAccount, Amount: 100})
	w.approve("F", true)
	run, _ := w.closed("F")
	if rec := w.bank.Ledger()["F"]; run.Status != "failed" || rec.Payments != 0 || rec.Releases != 1 || rec.Held {
		t.Fatalf("%s, bank %+v", run.Status, rec)
	}
}

// R10: the cancel arrives while the hold is being made, and the hold's reply is still on its way.
func TestCancelledLoanReleasesTheFunds(t *testing.T) {
	held, carryOn := make(chan struct{}), make(chan struct{})
	w := newWorld(t, func(b *Bank) {
		var once sync.Once
		b.log = func(op, _, _, _ string) {
			if op == "/reserve" {
				once.Do(func() { close(held) })
				<-carryOn
			}
		}
	})
	w.apply(Application{ID: "C", Customer: "Chen", Account: "1", Amount: 100})
	w.approve("C", true)
	<-held
	if _, err := w.client.CancelWorkflow(context.Background(), &pb.CancelWorkflowRequest{WorkflowId: "C"}); err != nil {
		t.Fatal(err)
	}
	close(carryOn)
	run, _ := w.closed("C")
	if rec := w.bank.Ledger()["C"]; run.Status != "cancelled" || rec.Held || rec.Releases != 1 || rec.Payments != 0 {
		t.Fatalf("%s, bank %+v", run.Status, rec)
	}
}

func TestHoldThatArrivesAfterItsReleaseIsRefused(t *testing.T) {
	b := NewBank(func(_, _, _, _ string) {})
	b.act("/release", "k1", bankRequest{ApplicationID: "X"})
	b.act("/reserve", "k2", bankRequest{ApplicationID: "X", Amount: 1})
	if rec := b.Ledger()["X"]; rec.Held {
		t.Fatal("funds are stuck")
	}
}
