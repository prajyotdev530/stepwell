// Package loan is the demo: a loan approval with fake customers and a fake bank.
package loan

import (
	"time"

	sw "github.com/prajyotdev530/stepwell/sdk"
)

const (
	Queue    = "loans"
	Workflow = "loan_approval.v1"
)

type Application struct {
	ID       string `json:"id"`
	Customer string `json:"customer"`
	Account  string `json:"account"`
	Amount   int64  `json:"amount"`
}

type KYCResult struct {
	Verified bool `json:"verified"`
}

type CreditReport struct {
	Rating int `json:"rating"`
}

type ScoreInput struct {
	KYC    KYCResult    `json:"kyc"`
	Report CreditReport `json:"report"`
}

type Score struct {
	Points int `json:"points"`
}

type Approval struct {
	Approved bool   `json:"approved"`
	By       string `json:"by"`
}

type Hold struct {
	ApplicationID string `json:"application_id"`
	Account       string `json:"account"`
	Amount        int64  `json:"amount"`
}

type Payout struct {
	ApplicationID string `json:"application_id"`
	Reference     string `json:"reference"`
}

type Decision struct {
	Status string `json:"status"`
	Score  Score  `json:"score"`
}

func LoanApproval(ctx sw.Context, app Application) (Decision, error) {
	kyc := sw.Execute[KYCResult](ctx, "verify_identity", app)
	credit := sw.Execute[CreditReport](ctx, "pull_credit_report", app)
	k, err := kyc.Get()
	if err != nil {
		return Decision{}, err
	}
	report, err := credit.Get()
	if err != nil {
		return Decision{}, err
	}
	score, err := sw.Execute[Score](ctx, "score", ScoreInput{k, report}).Get()
	if err != nil {
		return Decision{}, err
	}
	approval, ok, err := sw.WaitSignal[Approval](ctx, "approval", 24*time.Hour)
	if err != nil {
		return Decision{}, err
	}
	if !ok {
		return Decision{Status: "expired", Score: score}, nil
	}
	if !approval.Approved {
		return Decision{Status: "declined", Score: score}, nil
	}

	// Register the undo first: the hold may succeed even if its reply is lost.
	saga := sw.NewSaga(ctx)
	saga.Undo("release_funds", app.ID)
	hold, err := sw.Execute[Hold](ctx, "reserve_funds", app).Get()
	if err != nil {
		return Decision{}, saga.Rollback(err)
	}

	// Point of no return: once a payout starts, cancelling is ignored.
	noCancel := sw.WithoutCancel(ctx)
	payout, err := sw.Execute[Payout](noCancel, "pay_out", hold, sw.RetryForever()).Get()
	if err != nil { // only when the bank has confirmed it did not pay
		return Decision{}, saga.Rollback(err)
	}

	// A failed notification must not fail a paid loan.
	_, _ = sw.Execute[sw.Empty](noCancel, "notify", payout).Get()
	return Decision{Status: "paid", Score: score}, nil
}
