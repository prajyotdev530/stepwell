package sw

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	"github.com/prajyotdev530/stepwell/internal/history"
)

// Context is passed to workflow functions. It is not a context.Context: workflows have no
// real clock or deadline, only their history.
type Context struct {
	r           *replay
	cancellable bool
}

// Empty is the input or output of a step that has none.
type Empty struct{}

// WithoutCancel returns a context whose steps and waits ignore cancellation.
func WithoutCancel(ctx Context) Context {
	return Context{r: ctx.r}
}

// StepError is returned by Get when a step has failed for good.
type StepError struct {
	Step         string
	Message      string
	Attempts     int
	NonRetryable bool
}

func (e *StepError) Error() string {
	return fmt.Sprintf("step %s failed after %d attempt(s): %s", e.Step, e.Attempts, e.Message)
}

// RetryPolicy says how often a step is attempted. The delay doubles from Initial up to Max.
type RetryPolicy struct {
	MaxAttempts int
	Initial     time.Duration
	Max         time.Duration
}

type stepOptions struct {
	retry   RetryPolicy
	timeout time.Duration
}

type StepOption func(*stepOptions)

// Retry replaces the default of 5 attempts, starting at 1 second and doubling up to 60.
func Retry(p RetryPolicy) StepOption { return func(o *stepOptions) { o.retry = p } }

// RetryForever retries until the step succeeds or returns a NonRetryable error.
func RetryForever() StepOption {
	return func(o *stepOptions) { o.retry.MaxAttempts = history.MaxAttempts }
}

// Timeout limits each attempt. The default is 60 seconds.
func Timeout(d time.Duration) StepOption { return func(o *stepOptions) { o.timeout = d } }

// Future is the result of a step that may not have finished yet.
type Future[O any] struct {
	ctx  Context
	id   int64
	name string
	err  error
}

// Waitable is any Future, whatever its result type.
type Waitable interface {
	ready() (Context, int64, error)
}

func (f Future[O]) ready() (Context, int64, error) {
	return f.ctx, f.ctx.r.outcomes[f.id].seq, f.err
}

// Execute schedules a step and returns at once. Call Get to wait for its result.
func Execute[O any](ctx Context, name string, input any, opts ...StepOption) Future[O] {
	r := ctx.r
	r.check()
	f := Future[O]{ctx: ctx, name: name}
	if ctx.cancellable && r.cancelSeen {
		f.err = ErrCancelled
		return f
	}
	raw, err := json.Marshal(input)
	if err == nil && len(raw) > history.MaxPayload {
		err = fmt.Errorf("input is %d bytes, limit is %d", len(raw), history.MaxPayload)
	}
	if err != nil {
		f.err = fmt.Errorf("step %s: %w", name, err)
		return f
	}
	o := stepOptions{RetryPolicy{5, time.Second, time.Minute}, time.Minute}
	for _, opt := range opts {
		opt(&o)
	}
	f.id = r.issue(command{typ: history.StepScheduled, name: name}, func(c *pb.Command) {
		c.Kind = &pb.Command_ScheduleStep{ScheduleStep: &pb.ScheduleStep{
			Name: name, Input: string(raw), StartToClose: millis(o.timeout),
			Retry: &pb.RetryPolicy{MaxAttempts: int32(o.retry.MaxAttempts), Initial: millis(o.retry.Initial), Max: millis(o.retry.Max)}, //nolint:gosec // bounded by MaxAttempts
		}}
	})
	return f
}

// Get waits for the step and returns its result.
func (f Future[O]) Get() (O, error) {
	var out O
	r := f.ctx.r
	r.check()
	if f.err != nil {
		return out, f.err
	}
	done := r.outcomes[f.id]
	if err := r.await(f.ctx.cancellable, done.seq); err != nil {
		return out, err
	}
	if done.typ == history.StepFailed {
		e := &StepError{Step: f.name, Attempts: int(done.value.Attempt)}
		if done.value.Error != nil {
			e.Message, e.NonRetryable = done.value.Error.Message, done.value.Error.NonRetryable
		}
		return out, e
	}
	if err := json.Unmarshal(done.value.Result, &out); err != nil {
		return out, fmt.Errorf("step %s: decode result: %w", f.name, err)
	}
	return out, nil
}

// WaitFirst waits until one of the futures has finished and returns its index. When several
// have, the one whose event was saved first wins, so every replay picks the same one.
func WaitFirst(ctx Context, futures ...Waitable) (int, error) {
	ctx.r.check()
	if len(futures) == 0 {
		return 0, errors.New("WaitFirst needs at least one future")
	}
	best, bestSeq := 0, int64(0)
	for i, f := range futures {
		_, seq, err := f.ready()
		if err != nil {
			return i, nil
		}
		if seq > 0 && (bestSeq == 0 || seq < bestSeq) {
			best, bestSeq = i, seq
		}
	}
	return best, ctx.r.await(ctx.cancellable, bestSeq)
}

// WaitAll waits until every future has finished, whether it succeeded or not.
func WaitAll(ctx Context, futures ...Waitable) error {
	ctx.r.check()
	last := int64(0)
	for _, f := range futures {
		_, seq, err := f.ready()
		if err != nil {
			continue
		}
		if seq == 0 {
			return ctx.r.await(ctx.cancellable, 0)
		}
		last = max(last, seq)
	}
	if last == 0 {
		return nil
	}
	return ctx.r.await(ctx.cancellable, last)
}

// Sleep pauses the workflow. It may wake late, but never early.
func Sleep(ctx Context, d time.Duration) error {
	r := ctx.r
	r.check()
	if ctx.cancellable && r.cancelSeen {
		return ErrCancelled
	}
	id := r.issue(command{typ: history.TimerStarted}, func(c *pb.Command) {
		c.Kind = &pb.Command_StartTimer{StartTimer: &pb.StartTimer{Duration: millis(d)}}
	})
	return r.await(ctx.cancellable, r.outcomes[id].seq)
}

// WaitSignal waits for a signal with this name. It returns false if the limit passes first;
// a limit of 0 waits forever. Signals that arrived early are used oldest first.
func WaitSignal[T any](ctx Context, name string, limit time.Duration) (T, bool, error) {
	var out T
	r := ctx.r
	r.check()
	if ctx.cancellable && r.cancelSeen {
		return out, false, ErrCancelled
	}
	id := r.issue(command{typ: history.SignalWaitStarted, name: name}, func(c *pb.Command) {
		w := &pb.WaitSignal{Name: name}
		if limit > 0 {
			w.Limit = millis(limit)
		}
		c.Kind = &pb.Command_WaitSignal{WaitSignal: w}
	})
	fired := r.outcomes[id].seq
	s := r.nextSignal(name)
	if s == nil || (fired > 0 && fired < s.seq) {
		return out, false, r.await(ctx.cancellable, fired)
	}
	if err := r.await(ctx.cancellable, s.seq); err != nil {
		return out, false, err
	}
	s.used = true
	if err := json.Unmarshal(s.payload, &out); err != nil {
		return out, false, fmt.Errorf("signal %s: %w", name, err)
	}
	return out, true, nil
}

// Now is the time of the latest event the workflow has observed.
func Now(ctx Context) time.Time {
	ctx.r.check()
	return ctx.r.times[ctx.r.observed]
}

// NewID returns an ID that is unique and stays the same on every replay.
func NewID(ctx Context) string {
	ctx.r.check()
	ctx.r.nextNewID++
	return fmt.Sprintf("%s-%d", ctx.r.runID, ctx.r.nextNewID)
}
