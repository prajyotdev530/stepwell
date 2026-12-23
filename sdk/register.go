package sw

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"

	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	"github.com/prajyotdev530/stepwell/internal/history"
	"github.com/prajyotdev530/stepwell/internal/store"
)

type stepFunc func(ctx context.Context, input json.RawMessage) (json.RawMessage, error)

func wrapWorkflow[I, O any](fn func(Context, I) (O, error)) workflowFunc {
	return func(ctx Context, input json.RawMessage) (json.RawMessage, error) {
		var in I
		if err := json.Unmarshal(input, &in); err != nil {
			return nil, fmt.Errorf("decode workflow input: %w", err)
		}
		out, err := fn(ctx, in)
		if err != nil {
			return nil, err
		}
		return json.Marshal(out)
	}
}

func wrapStep[I, O any](fn func(context.Context, I) (O, error)) stepFunc {
	return func(ctx context.Context, input json.RawMessage) (raw json.RawMessage, err error) {
		defer func() {
			if p := recover(); p != nil {
				err = fmt.Errorf("step panicked: %v\n%s", p, debug.Stack())
			}
		}()
		var in I
		if err := json.Unmarshal(input, &in); err != nil {
			return nil, NonRetryable(fmt.Errorf("decode step input: %w", err))
		}
		out, err := fn(ctx, in)
		if err != nil {
			return nil, err
		}
		return json.Marshal(out)
	}
}

type nonRetryable struct{ error }

func (e nonRetryable) Unwrap() error { return e.error }

// NonRetryable marks a step error as final, whatever the retry policy says.
func NonRetryable(err error) error { return nonRetryable{err} }

func stepFailure(err error) *pb.Error {
	var final nonRetryable
	return &pb.Error{Message: err.Error(), NonRetryable: errors.As(err, &final)}
}

type keyType struct{}

// IdempotencyKey is the run ID plus the step's number. It is the same on every attempt, so
// pass it to any service that can ignore repeated requests.
func IdempotencyKey(ctx context.Context) string {
	key, _ := ctx.Value(keyType{}).(string)
	return key
}

func withKey(ctx context.Context, runID string, commandID int64) context.Context {
	return context.WithValue(ctx, keyType{}, fmt.Sprintf("%s/%d", runID, commandID))
}

func toEvents(rows []store.Event) []*pb.Event {
	events := make([]*pb.Event, len(rows))
	for i, e := range rows {
		events[i] = &pb.Event{Seq: e.Seq, Type: e.Type, CommandId: e.CommandID.Int64, Payload: string(e.Payload), CreatedAt: timestamppb.New(e.CreatedAt.Time)}
	}
	return events
}

func workflowType(events []*pb.Event) (string, error) {
	var started history.Started
	if len(events) == 0 {
		return "", errors.New("history is empty")
	}
	err := json.Unmarshal([]byte(events[0].Payload), &started)
	return started.Type, err
}
