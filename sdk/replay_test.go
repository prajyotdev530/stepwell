package sw

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	"github.com/prajyotdev530/stepwell/internal/history"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// past builds a history in memory; each event is one second after the last.
type past []*pb.Event

func begin(input any) past {
	raw, _ := json.Marshal(input)
	return past{}.add(history.WorkflowStarted, 0, history.Started{Input: raw})
}

func (p past) add(typ string, id int64, payload any) past {
	raw, err := json.Marshal(payload)
	if err != nil {
		panic(err)
	}
	seq := int64(len(p) + 1)
	return append(p[:len(p):len(p)], &pb.Event{Seq: seq, Type: typ, CommandId: id, Payload: string(raw),
		CreatedAt: timestamppb.New(epoch.Add(time.Duration(seq) * time.Second))})
}
func (p past) step(id int64, name string) past {
	return p.add(history.StepScheduled, id, history.Scheduled{Name: name})
}
func (p past) done(id int64, result any) past {
	raw, _ := json.Marshal(result)
	return p.add(history.StepCompleted, id, history.Outcome{Result: raw, Attempt: 1})
}
func (p past) signal(name string, v any) past {
	raw, _ := json.Marshal(v)
	return p.add(history.SignalReceived, 0, history.Signal{Name: name, Payload: raw})
}

func play[I, O any](t *testing.T, fn func(Context, I) (O, error), p past) decision {
	t.Helper()
	d := runReplay("run", wrapWorkflow(fn), p)
	if d.failure != nil {
		t.Fatal(d.failure)
	}
	return d
}

func names(d decision) (out []string) {
	for _, c := range d.commands {
		out = append(out, c.GetScheduleStep().GetName())
	}
	return out
}

func wantResult(t *testing.T, d decision, want string) {
	t.Helper()
	if d.mismatch != nil || d.close == nil || d.close.Status != "completed" || d.close.Result != want {
		t.Fatalf("got close %v, mismatch %v; want result %s", d.close, d.mismatch, want)
	}
}

func addTwice(ctx Context, n int) (int, error) {
	a, err := Execute[int](ctx, "first", n).Get()
	if err != nil {
		return 0, err
	}
	return Execute[int](ctx, "second", a).Get()
}

func TestReplayStopsAndResumes(t *testing.T) {
	p := begin(1)
	d := play(t, addTwice, p)
	if got := names(d); len(got) != 1 || got[0] != "first" || d.close != nil {
		t.Fatalf("commands %v close %v", got, d.close)
	}
	p = p.step(1, "first")
	if d := play(t, addTwice, p); len(d.commands) != 0 || d.close != nil {
		t.Fatalf("waiting replay decided %+v", d)
	}
	p = p.done(1, 2)
	if got := names(play(t, addTwice, p)); len(got) != 1 || got[0] != "second" {
		t.Fatalf("commands %v", got)
	}
	wantResult(t, play(t, addTwice, p.step(2, "second").done(2, 3)), "3")
}

func TestParallelStepsAreScheduledTogether(t *testing.T) {
	both := func(ctx Context, n int) (int, error) {
		a, b := Execute[int](ctx, "a", n), Execute[int](ctx, "b", n)
		if err := WaitAll(ctx, a, b); err != nil {
			return 0, err
		}
		x, _ := a.Get()
		y, _ := b.Get()
		return x*10 + y, nil
	}
	p := begin(1)
	if got := names(play(t, both, p)); len(got) != 2 {
		t.Fatalf("commands %v", got)
	}
	p = p.step(1, "a").step(2, "b").done(2, 5)
	if d := play(t, both, p); d.close != nil {
		t.Fatal("finished before both steps had")
	}
	wantResult(t, play(t, both, p.done(1, 4)), "45")
}

func TestFirstToFinishIsTheSameOnEveryReplay(t *testing.T) {
	race := func(ctx Context, n int) (int, error) {
		return WaitFirst(ctx, Execute[int](ctx, "a", n), Execute[int](ctx, "b", n))
	}
	p := begin(1).step(1, "a").step(2, "b").done(2, 5)
	wantResult(t, play(t, race, p), "1")
	wantResult(t, play(t, race, p.done(1, 4)), "1")
}

func TestMismatchIsCaught(t *testing.T) {
	swapped := func(ctx Context, n int) (int, error) {
		a, err := Execute[int](ctx, "second", n).Get()
		if err != nil {
			return 0, err
		}
		return Execute[int](ctx, "first", a).Get()
	}
	shorter := func(Context, int) (int, error) { return 0, nil }
	p := begin(1).step(1, "first").done(1, 2)
	for name, fn := range map[string]func(Context, int) (int, error){"swapped": swapped, "shorter": shorter} {
		if d := play(t, fn, p); d.mismatch == nil || d.close != nil || d.commands != nil {
			t.Errorf("%s code was accepted: %+v", name, d)
		}
	}
}

func TestUserCodeCannotSwallowTheStop(t *testing.T) {
	stubborn := func(ctx Context, n int) (out int, err error) {
		try := func(name string) {
			defer func() { _ = recover() }()
			_, _ = Execute[int](ctx, name, n).Get()
		}
		try("a")
		try("b")
		return 7, nil
	}
	d := play(t, stubborn, begin(1))
	if got := names(d); len(got) != 1 || d.close != nil {
		t.Fatalf("commands %v close %v", got, d.close)
	}
}

func TestPanicIsAFailureNotAResult(t *testing.T) {
	boom := func(Context, int) (int, error) { panic("boom") }
	if d := runReplay("run", wrapWorkflow(boom), begin(1)); d.failure == nil || d.close != nil {
		t.Fatalf("got %+v", d)
	}
}

func TestSignals(t *testing.T) {
	wait := func(ctx Context, _ int) ([]string, error) {
		var got []string
		for range 2 {
			s, ok, err := WaitSignal[string](ctx, "go", time.Hour)
			if err != nil {
				return nil, err
			}
			if !ok {
				s = "timeout"
			}
			got = append(got, s)
		}
		return got, nil
	}
	started := func(p past, id int64) past {
		return p.add(history.SignalWaitStarted, id, history.SignalWait{Name: "go"})
	}

	early := begin(0).signal("other", "x").signal("go", "one").signal("go", "two")
	wantResult(t, play(t, wait, early), `["one","two"]`)

	// The timer has the lower event number, so the signal goes to the next wait.
	late := started(started(begin(0), 1).add(history.TimerFired, 1, struct{}{}).signal("go", "one"), 2)
	wantResult(t, play(t, wait, late), `["timeout","one"]`)
}

func TestCancelIsSeenOnlyAtWaits(t *testing.T) {
	fn := func(ctx Context, n int) (string, error) {
		_, err := Execute[int](ctx, "a", n).Get()
		if err == nil {
			_, err = Execute[int](ctx, "b", n).Get()
		}
		if !errors.Is(err, ErrCancelled) {
			return "not cancelled", err
		}
		if _, err := Execute[int](ctx, "never", n).Get(); !errors.Is(err, ErrCancelled) {
			return "scheduled after cancel", nil
		}
		_, err2 := Execute[int](WithoutCancel(ctx), "cleanup", n).Get()
		return "", errors.Join(err, err2)
	}
	// The result of a came before the cancel, so it counts; b is the wait that sees the cancel.
	p := begin(1).step(1, "a").done(1, 1).add(history.CancelRequested, 0, struct{}{})
	d := play(t, fn, p)
	if got := names(d); len(got) != 2 || got[0] != "b" || got[1] != "cleanup" {
		t.Fatalf("commands %v", got)
	}
	d = play(t, fn, p.step(2, "b").step(3, "cleanup").done(2, 1).done(3, 1))
	if d.close == nil || d.close.Status != "cancelled" {
		t.Fatalf("close %v mismatch %v", d.close, d.mismatch)
	}
}

func TestNowAndNewIDAreReplaySafe(t *testing.T) {
	fn := func(ctx Context, n int) ([]string, error) {
		before := Now(ctx)
		if _, err := Execute[int](ctx, "a", n).Get(); err != nil {
			return nil, err
		}
		return []string{Now(ctx).Sub(before).String(), NewID(ctx), NewID(ctx)}, nil
	}
	p := begin(1).step(1, "a").done(1, 1)
	want := `["2s","run-1","run-2"]`
	wantResult(t, play(t, fn, p), want)
	wantResult(t, play(t, fn, p.signal("later", 1)), want)
}
