// Package sw is the Stepwell SDK. Workflows are ordinary Go functions that are rebuilt by
// replaying their saved history, so they must make the same choices every time they run.
package sw

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime/debug"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	"github.com/prajyotdev530/stepwell/internal/history"
)

// ErrCancelled is returned by waits, and by new steps, once a workflow has seen a cancel request.
var ErrCancelled = errors.New("workflow cancelled")

type workflowFunc func(ctx Context, input json.RawMessage) (json.RawMessage, error)

// stopped unwinds a workflow function that cannot continue yet. It is private so that user
// code cannot recognise it, and every later SDK call raises it again so user code cannot
// swallow it either.
type stopped struct{}

type command struct {
	typ   string
	name  string
	input json.RawMessage
}

type outcome struct {
	seq   int64
	typ   string
	value history.Outcome
}

type signal struct {
	seq     int64
	name    string
	payload json.RawMessage
	used    bool
}

type replay struct {
	runID    string
	times    map[int64]time.Time
	saved    map[int64]command
	outcomes map[int64]outcome
	signals  []*signal
	// cancelSeq is the event number of the cancel request, or 0.
	cancelSeq int64

	nextID     int64
	nextNewID  int64
	observed   int64
	cancelSeen bool
	stopped    bool
	mismatch   error
	commands   []*pb.Command
	// strict also compares step inputs. Workers don't, so that a deploy may change them.
	strict bool
}

// decision is what one replay of a workflow function produced.
type decision struct {
	commands []*pb.Command
	close    *pb.CloseRun
	// mismatch means the code does not match the history; failure means the code panicked.
	mismatch error
	failure  error
}

func runReplay(runID string, fn workflowFunc, events []*pb.Event) decision {
	return newReplay(runID).run(fn, events)
}

func newReplay(runID string) *replay {
	return &replay{
		runID:    runID,
		times:    map[int64]time.Time{},
		saved:    map[int64]command{},
		outcomes: map[int64]outcome{},
	}
}

func (r *replay) run(fn workflowFunc, events []*pb.Event) decision {
	input, err := r.load(events)
	if err != nil {
		return decision{failure: err}
	}
	result, err, failure := r.call(fn, input)
	if r.mismatch == nil && failure == nil {
		for id, c := range r.saved {
			if id > r.nextID {
				r.mismatch = fmt.Errorf("history has %s %q as command %d, but the code never reached it", c.typ, c.name, id)
				break
			}
		}
	}
	switch {
	case r.mismatch != nil:
		return decision{mismatch: r.mismatch}
	case failure != nil:
		return decision{failure: failure}
	case r.stopped:
		return decision{commands: r.commands}
	}
	return decision{commands: r.commands, close: closeRun(result, err)}
}

func closeRun(result json.RawMessage, err error) *pb.CloseRun {
	if err == nil && len(result) > history.MaxPayload {
		err = fmt.Errorf("workflow result is %d bytes, limit is %d", len(result), history.MaxPayload)
	}
	switch {
	case err == nil:
		return &pb.CloseRun{Status: "completed", Result: string(result)}
	case errors.Is(err, ErrCancelled):
		return &pb.CloseRun{Status: "cancelled", Error: &pb.Error{Message: err.Error()}}
	default:
		return &pb.CloseRun{Status: "failed", Error: &pb.Error{Message: err.Error()}}
	}
}

func (r *replay) load(events []*pb.Event) (json.RawMessage, error) {
	if len(events) == 0 || events[0].Type != history.WorkflowStarted {
		return nil, errors.New("history does not begin with WorkflowStarted")
	}
	var started history.Started
	for _, e := range events {
		r.times[e.Seq] = e.CreatedAt.AsTime()
		var err error
		raw := []byte(e.Payload)
		switch e.Type {
		case history.WorkflowStarted:
			r.observed = e.Seq
			err = json.Unmarshal(raw, &started)
		case history.StepScheduled:
			var p history.Scheduled
			err = json.Unmarshal(raw, &p)
			r.save(e, command{e.Type, p.Name, p.Input})
		case history.TimerStarted:
			r.save(e, command{typ: e.Type})
		case history.SignalWaitStarted:
			var p history.SignalWait
			err = json.Unmarshal(raw, &p)
			r.save(e, command{typ: e.Type, name: p.Name})
		case history.StepCompleted, history.StepFailed, history.TimerFired:
			var p history.Outcome
			err = json.Unmarshal(raw, &p)
			r.outcomes[e.CommandId] = outcome{e.Seq, e.Type, p}
		case history.SignalReceived:
			var p history.Signal
			err = json.Unmarshal(raw, &p)
			r.signals = append(r.signals, &signal{seq: e.Seq, name: p.Name, payload: p.Payload})
		case history.CancelRequested:
			r.cancelSeq = e.Seq
		}
		if err != nil {
			return nil, fmt.Errorf("event %d (%s): %w", e.Seq, e.Type, err)
		}
	}
	return started.Input, nil
}

func (r *replay) save(e *pb.Event, c command) {
	if _, dup := r.saved[e.CommandId]; dup {
		r.mismatch = fmt.Errorf("history has command %d twice", e.CommandId)
	}
	r.saved[e.CommandId] = c
}

func (r *replay) call(fn workflowFunc, input json.RawMessage) (result json.RawMessage, err, failure error) {
	if r.mismatch != nil {
		return nil, nil, nil
	}
	defer func() {
		p := recover()
		if _, ok := p.(stopped); p != nil && !ok && !r.stopped {
			failure = fmt.Errorf("workflow panicked: %v\n%s", p, debug.Stack())
		}
	}()
	result, err = fn(Context{r: r, cancellable: true}, input)
	return result, err, nil
}

func (r *replay) stop() {
	r.stopped = true
	panic(stopped{})
}

func (r *replay) check() {
	if r.stopped {
		panic(stopped{})
	}
}

// issue gives the next command its number and either matches it against history or queues it.
func (r *replay) issue(c command, build func(*pb.Command)) int64 {
	r.nextID++
	id := r.nextID
	saved, ok := r.saved[id]
	if !ok {
		r.commands = append(r.commands, built(id, build))
		return id
	}
	if want := built(id, build).GetScheduleStep(); r.strict && want != nil && !sameJSON(saved.input, []byte(want.Input)) {
		r.mismatch = fmt.Errorf("command %d (%s) had input %s in history, now %s", id, c.name, saved.input, want.Input)
		r.stop()
	}
	if saved.typ != c.typ || saved.name != c.name {
		r.mismatch = fmt.Errorf("command %d is %s %q in history, but the code asked for %s %q", id, saved.typ, saved.name, c.typ, c.name)
		r.stop()
	}
	return id
}

// await decides a wait that is satisfied by event number ready (0 if it has not happened).
// A cancel request counts only if its event came first.
func (r *replay) await(cancellable bool, ready int64) error {
	if cancellable && r.cancelSeq > 0 && (ready == 0 || r.cancelSeq < ready) {
		r.cancelSeen = true
		r.observe(r.cancelSeq)
		return ErrCancelled
	}
	if ready == 0 {
		r.stop()
	}
	r.observe(ready)
	return nil
}

func (r *replay) observe(seq int64) { r.observed = max(r.observed, seq) }

func (r *replay) nextSignal(name string) *signal {
	for _, s := range r.signals {
		if !s.used && s.name == name {
			return s
		}
	}
	return nil
}

func millis(d time.Duration) *durationpb.Duration { return durationpb.New(d.Round(time.Millisecond)) }

func built(id int64, build func(*pb.Command)) *pb.Command {
	c := &pb.Command{CommandId: id}
	build(c)
	return c
}

func sameJSON(a, b []byte) bool {
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && reflect.DeepEqual(x, y)
}

// CheckReplay replays the full history of a closed run and reports any difference between
// what the code decides now and what was saved.
func CheckReplay[I, O any](fn func(Context, I) (O, error), runID string, events []*pb.Event) error {
	r := newReplay(runID)
	r.strict = true
	d := r.run(wrapWorkflow(fn), events)
	if err := errors.Join(d.mismatch, d.failure); err != nil {
		return err
	}
	if len(d.commands) > 0 {
		return fmt.Errorf("replay issued %d commands that history doesn't have", len(d.commands))
	}
	if d.close == nil {
		return errors.New("replay did not finish")
	}
	last := events[len(events)-1]
	status := map[string]string{history.WorkflowCompleted: "completed", history.WorkflowFailed: "failed", history.WorkflowCancelled: "cancelled"}[last.Type]
	var saved history.Closed
	if err := json.Unmarshal([]byte(last.Payload), &saved); err != nil {
		return err
	}
	if status != d.close.Status || (status == "completed" && !sameJSON(saved.Result, []byte(d.close.Result))) {
		return fmt.Errorf("history ends with %s %s, replay with %s %s", last.Type, saved.Result, d.close.Status, d.close.Result)
	}
	return nil
}
