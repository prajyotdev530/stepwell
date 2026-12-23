package loan

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"
)

// ClosedAccount is an account the bank always refuses to pay into.
const ClosedAccount = "closed"

// Record is what the bank did for one application.
type Record struct {
	Held     bool `json:"held"`
	Payments int  `json:"payments"`
	Refusals int  `json:"refusals"`
	Releases int  `json:"releases"`
	// PayCalls counts every payout request, including repeats the bank ignored.
	PayCalls int `json:"pay_calls"`
	// Released stops a hold request that arrives after its own release.
	Released bool `json:"released"`
}

// Bank is a fake bank. It ignores repeated idempotency keys and logs every call.
type Bank struct {
	// ReplyDelay holds back payout replies, after the money has moved.
	ReplyDelay time.Duration
	// Flakiness is the share of calls that fail: half before acting, half after.
	Flakiness float64

	mu      sync.Mutex
	records map[string]*Record
	replies map[string]reply // by idempotency key
	log     func(op, key, application, outcome string)
}

type reply struct {
	status int
	body   any
}

func NewBank(log func(op, key, application, outcome string)) *Bank {
	return &Bank{records: map[string]*Record{}, replies: map[string]reply{}, log: log}
}

// Ledger returns a copy of the bank's records by application ID.
func (b *Bank) Ledger() map[string]Record {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make(map[string]Record, len(b.records))
	for id, r := range b.records {
		out[id] = *r
	}
	return out
}

type bankRequest struct {
	ApplicationID string `json:"application_id"`
	Account       string `json:"account"`
	Amount        int64  `json:"amount"`
}

func (b *Bank) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/ledger" {
		_ = json.NewEncoder(w).Encode(b.Ledger())
		return
	}
	var req bankRequest
	key := r.Header.Get("Idempotency-Key")
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || key == "" || req.ApplicationID == "" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	luck := rand.Float64() //nolint:gosec // a coin toss
	if luck < b.Flakiness/2 {
		http.Error(w, "try again later", http.StatusServiceUnavailable)
		return
	}
	res := b.act(r.URL.Path, key, req)
	if luck < b.Flakiness {
		panic(http.ErrAbortHandler) // the caller never learns what happened
	}
	if r.URL.Path == "/pay" {
		time.Sleep(b.ReplyDelay)
	}
	w.WriteHeader(res.status)
	_ = json.NewEncoder(w).Encode(res.body)
}

func (b *Bank) act(op, key string, req bankRequest) reply {
	b.mu.Lock()
	defer b.mu.Unlock()
	rec := b.records[req.ApplicationID]
	if rec == nil {
		rec = &Record{}
		b.records[req.ApplicationID] = rec
	}
	if op == "/pay" {
		rec.PayCalls++
	}
	if res, seen := b.replies[key]; seen {
		b.log(op, key, req.ApplicationID, "repeat, nothing done")
		return res
	}
	res, outcome := rec.apply(op, key, req)
	b.replies[key] = res
	b.log(op, key, req.ApplicationID, outcome)
	return res
}

func (rec *Record) apply(op, key string, req bankRequest) (reply, string) {
	refuse := func(why string) (reply, string) { return reply{http.StatusUnprocessableEntity, why}, "refused: " + why }
	switch op {
	case "/reserve":
		if rec.Released {
			return refuse("application was already released")
		}
		rec.Held = true
		return reply{http.StatusOK, Hold(req)}, "funds held"
	case "/release":
		rec.Released = true
		if !rec.Held {
			return reply{http.StatusOK, nil}, "nothing was held"
		}
		rec.Held = false
		rec.Releases++
		return reply{http.StatusOK, nil}, "funds released"
	case "/pay":
		if req.Account == ClosedAccount {
			rec.Refusals++
			return refuse("account is closed")
		}
		if !rec.Held {
			return refuse("no funds are held")
		}
		rec.Payments++
		return reply{http.StatusOK, Payout{req.ApplicationID, "ref-" + key}}, fmt.Sprintf("paid %d", req.Amount)
	}
	return reply{http.StatusNotFound, nil}, "unknown call"
}
