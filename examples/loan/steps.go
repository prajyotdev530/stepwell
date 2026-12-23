package loan

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"net/http"

	sw "github.com/prajyotdev530/stepwell/sdk"
)

// Register adds the workflow and its steps to a worker. bankURL is where the fake bank listens.
func Register(w *sw.Worker, bankURL string) {
	s := steps{bank: bankURL}
	sw.RegisterWorkflow(w, Workflow, LoanApproval)
	sw.RegisterStep(w, "verify_identity", s.verifyIdentity)
	sw.RegisterStep(w, "pull_credit_report", s.pullCreditReport)
	sw.RegisterStep(w, "score", s.score)
	sw.RegisterStep(w, "reserve_funds", s.reserveFunds)
	sw.RegisterStep(w, "release_funds", s.releaseFunds)
	sw.RegisterStep(w, "pay_out", s.payOut)
	sw.RegisterStep(w, "notify", s.notify)
}

type steps struct{ bank string }

func (s steps) verifyIdentity(_ context.Context, app Application) (KYCResult, error) {
	return KYCResult{Verified: app.Customer != ""}, nil
}

func (s steps) pullCreditReport(_ context.Context, app Application) (CreditReport, error) {
	h := fnv.New32a()
	_, _ = h.Write([]byte(app.Customer))
	return CreditReport{Rating: 300 + int(h.Sum32()%600)}, nil
}

func (s steps) score(_ context.Context, in ScoreInput) (Score, error) {
	if !in.KYC.Verified {
		return Score{}, nil
	}
	return Score{Points: in.Report.Rating / 9}, nil
}

func (s steps) reserveFunds(ctx context.Context, app Application) (Hold, error) {
	return call[Hold](ctx, s.bank+"/reserve", bankRequest{app.ID, app.Account, app.Amount})
}

func (s steps) releaseFunds(ctx context.Context, applicationID string) (sw.Empty, error) {
	return call[sw.Empty](ctx, s.bank+"/release", bankRequest{ApplicationID: applicationID})
}

func (s steps) payOut(ctx context.Context, hold Hold) (Payout, error) {
	return call[Payout](ctx, s.bank+"/pay", bankRequest(hold))
}

func (s steps) notify(_ context.Context, p Payout) (sw.Empty, error) {
	slog.Info("customer notified", "application", p.ApplicationID, "reference", p.Reference)
	return sw.Empty{}, nil
}

// call treats only an explicit refusal as final. Anything unclear, such as a timeout, is
// retried with the same key until the bank says yes or no.
func call[T any](ctx context.Context, url string, body bankRequest) (T, error) {
	var out T
	raw, err := json.Marshal(body)
	if err != nil {
		return out, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return out, err
	}
	req.Header.Set("Idempotency-Key", sw.IdempotencyKey(ctx))
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return out, err
	}
	defer func() { _ = res.Body.Close() }()
	reply, err := io.ReadAll(res.Body)
	switch {
	case err != nil:
		return out, err
	case res.StatusCode == http.StatusUnprocessableEntity:
		return out, sw.NonRetryable(fmt.Errorf("bank refused: %s", bytes.TrimSpace(reply)))
	case res.StatusCode != http.StatusOK:
		return out, fmt.Errorf("bank answered %s", res.Status)
	}
	return out, json.Unmarshal(reply, &out)
}
