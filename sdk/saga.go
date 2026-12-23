package sw

import "encoding/json"

// Saga remembers how to undo work that later steps may make pointless.
type Saga struct {
	ctx   Context
	undos []undo
}

type undo struct {
	step  string
	input any
}

func NewSaga(ctx Context) *Saga { return &Saga{ctx: ctx} }

// Undo registers an undo step. Register it before the step it undoes, because that step may
// succeed even if its reply is lost.
func (s *Saga) Undo(step string, input any) { s.undos = append(s.undos, undo{step, input}) }

// Rollback runs the undo steps in reverse order, even if the workflow was cancelled, and
// returns err.
func (s *Saga) Rollback(err error) error {
	ctx := WithoutCancel(s.ctx)
	for i := len(s.undos) - 1; i >= 0; i-- {
		// An undo that fails for good stays visible in the history; the others must still run.
		_, _ = Execute[json.RawMessage](ctx, s.undos[i].step, s.undos[i].input, RetryForever()).Get()
	}
	s.undos = nil
	return err
}
