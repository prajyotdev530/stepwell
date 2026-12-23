// Package server exposes the engine over Connect.
package server

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	"github.com/prajyotdev530/stepwell/gen/stepwell/v1/stepwellv1connect"
	"github.com/prajyotdev530/stepwell/internal/engine"
	"github.com/prajyotdev530/stepwell/internal/history"
	"github.com/prajyotdev530/stepwell/internal/store"
	"github.com/prajyotdev530/stepwell/web"
)

type service struct{ e *engine.Engine }

// New returns the server's HTTP handler. Everything but the dashboard's
// static files and the health check needs the shared token.
func New(e *engine.Engine, token string) http.Handler {
	mux := http.NewServeMux()
	path, api := stepwellv1connect.NewStepwellServiceHandler(service{e})
	mux.Handle(path, requireToken(token, api))
	mux.Handle("GET /metrics", requireToken(token, promhttp.HandlerFor(e.Metrics(), promhttp.HandlerOpts{})))
	mux.Handle("/", web.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return mux
}

func requireToken(token string, next http.Handler) http.Handler {
	want := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			http.Error(w, "missing or wrong token", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func apiError(err error) error {
	code := connect.CodeUnavailable
	switch {
	case err == nil:
		return nil
	case errors.Is(err, engine.ErrInvalid):
		code = connect.CodeInvalidArgument
	case errors.Is(err, engine.ErrNotFound):
		code = connect.CodeNotFound
	case errors.Is(err, engine.ErrStaleClaim), errors.Is(err, engine.ErrClosed):
		code = connect.CodeFailedPrecondition
	}
	return connect.NewError(code, err)
}

func stamp(t pgtype.Timestamptz) *timestamppb.Timestamp {
	if !t.Valid || t.InfinityModifier != pgtype.Finite {
		return nil
	}
	return timestamppb.New(t.Time)
}

func message(raw json.RawMessage) string {
	var e history.Error
	if len(raw) == 0 || json.Unmarshal(raw, &e) != nil {
		return ""
	}
	return e.Message
}

func toRun(r store.Run) *pb.Run {
	return &pb.Run{WorkflowId: r.WorkflowID, RunId: r.ID.String(), Type: r.Type, Queue: r.Queue, Status: r.Status,
		Input: string(r.Input), Result: string(r.Result), Error: message(r.Error), LastSeq: r.LastSeq,
		CreatedAt: stamp(r.CreatedAt), ClosedAt: stamp(r.ClosedAt)}
}

func toEvents(rows []store.Event) []*pb.Event {
	events := make([]*pb.Event, len(rows))
	for i, e := range rows {
		events[i] = &pb.Event{Seq: e.Seq, Type: e.Type, CommandId: e.CommandID.Int64, Payload: string(e.Payload), CreatedAt: stamp(e.CreatedAt)}
	}
	return events
}

func toClaim(c *pb.StepClaim) (engine.StepClaim, error) {
	id, err := engine.ParseID(c.GetRunId())
	return engine.StepClaim{RunID: id, CommandID: c.GetCommandId(), WorkerID: c.GetWorkerId(), Attempt: c.GetAttempt()}, err
}

func (s service) StartWorkflow(ctx context.Context, r *pb.StartWorkflowRequest) (*pb.StartWorkflowResponse, error) {
	run, err := s.e.StartWorkflow(ctx, r.WorkflowId, r.Type, r.Queue, json.RawMessage(r.Input))
	if err != nil {
		return nil, apiError(err)
	}
	return &pb.StartWorkflowResponse{Run: toRun(run)}, nil
}

func (s service) GetRun(ctx context.Context, r *pb.GetRunRequest) (*pb.GetRunResponse, error) {
	run, err := s.e.GetRun(ctx, r.WorkflowId)
	if err != nil {
		return nil, apiError(err)
	}
	tasks, err := s.e.PendingSteps(ctx, run.ID)
	if err != nil {
		return nil, apiError(err)
	}
	res := &pb.GetRunResponse{Run: toRun(run)}
	for _, t := range tasks {
		res.PendingSteps = append(res.PendingSteps, &pb.PendingStep{CommandId: t.CommandID, Name: t.Name, Attempt: t.Attempt,
			MaxAttempts: t.MaxAttempts, WorkerId: t.WorkerID.String, LastError: message(t.LastError), AvailableAt: stamp(t.AvailableAt)})
	}
	return res, nil
}

func (s service) ListRuns(ctx context.Context, r *pb.ListRunsRequest) (*pb.ListRunsResponse, error) {
	runs, err := s.e.ListRuns(ctx, r.Status, r.Limit)
	if err != nil {
		return nil, apiError(err)
	}
	res := &pb.ListRunsResponse{}
	for _, run := range runs {
		res.Runs = append(res.Runs, toRun(run))
	}
	return res, nil
}

func (s service) GetHistory(ctx context.Context, r *pb.GetHistoryRequest) (*pb.GetHistoryResponse, error) {
	run, err := s.e.GetRun(ctx, r.WorkflowId)
	if err != nil {
		return nil, apiError(err)
	}
	events, err := s.e.GetHistory(ctx, run.ID)
	if err != nil {
		return nil, apiError(err)
	}
	return &pb.GetHistoryResponse{Events: toEvents(events)}, nil
}

func (s service) SignalWorkflow(ctx context.Context, r *pb.SignalWorkflowRequest) (*pb.SignalWorkflowResponse, error) {
	return &pb.SignalWorkflowResponse{}, apiError(s.e.SignalWorkflow(ctx, r.WorkflowId, r.Name, r.SignalId, json.RawMessage(r.Payload)))
}

func (s service) CancelWorkflow(ctx context.Context, r *pb.CancelWorkflowRequest) (*pb.CancelWorkflowResponse, error) {
	return &pb.CancelWorkflowResponse{}, apiError(s.e.CancelWorkflow(ctx, r.WorkflowId))
}

func (s service) PollWorkflowTask(ctx context.Context, r *pb.PollWorkflowTaskRequest) (*pb.PollWorkflowTaskResponse, error) {
	tasks, err := s.e.PollWorkflowTasks(ctx, r.Queue, r.WorkerId, r.MaxTasks)
	if err != nil {
		return nil, apiError(err)
	}
	res := &pb.PollWorkflowTaskResponse{}
	for _, t := range tasks {
		res.Tasks = append(res.Tasks, &pb.WorkflowTask{RunId: t.RunID.String(), Claim: t.Claim, Events: toEvents(t.Events)})
	}
	return res, nil
}

func (s service) CompleteWorkflowTask(ctx context.Context, r *pb.CompleteWorkflowTaskRequest) (*pb.CompleteWorkflowTaskResponse, error) {
	id, err := engine.ParseID(r.RunId)
	if err != nil {
		return nil, apiError(err)
	}
	accepted, err := s.e.CompleteWorkflowTask(ctx, engine.Completion{RunID: id, WorkerID: r.WorkerId, Claim: r.Claim,
		SeenSeq: r.SeenSeq, Commands: r.Commands, Close: r.Close})
	if err != nil {
		return nil, apiError(err)
	}
	return &pb.CompleteWorkflowTaskResponse{Accepted: accepted}, nil
}

func (s service) FailWorkflowTask(ctx context.Context, r *pb.FailWorkflowTaskRequest) (*pb.FailWorkflowTaskResponse, error) {
	id, err := engine.ParseID(r.RunId)
	if err != nil {
		return nil, apiError(err)
	}
	return &pb.FailWorkflowTaskResponse{}, apiError(s.e.FailWorkflowTask(ctx, id, r.WorkerId, r.Claim, r.Error, r.Mismatch))
}

func (s service) PollStepTask(ctx context.Context, r *pb.PollStepTaskRequest) (*pb.PollStepTaskResponse, error) {
	tasks, err := s.e.PollStepTasks(ctx, r.Queue, r.WorkerId, r.MaxTasks)
	if err != nil {
		return nil, apiError(err)
	}
	res := &pb.PollStepTaskResponse{}
	for _, t := range tasks {
		res.Tasks = append(res.Tasks, &pb.StepTask{RunId: t.RunID.String(), CommandId: t.CommandID, Name: t.Name, Input: string(t.Input),
			Attempt: t.Attempt, StartToClose: durationpb.New(engine.Duration(t.StartToClose)), Lease: durationpb.New(s.e.StepLease())})
	}
	return res, nil
}

func (s service) CompleteStep(ctx context.Context, r *pb.CompleteStepRequest) (*pb.CompleteStepResponse, error) {
	claim, err := toClaim(r.Claim)
	if err == nil {
		err = s.e.CompleteStep(ctx, claim, json.RawMessage(r.Result))
	}
	return &pb.CompleteStepResponse{}, apiError(err)
}

func (s service) FailStep(ctx context.Context, r *pb.FailStepRequest) (*pb.FailStepResponse, error) {
	claim, err := toClaim(r.Claim)
	if err == nil && r.Release {
		err = s.e.ReleaseStep(ctx, claim)
	} else if err == nil {
		err = s.e.FailStep(ctx, claim, r.Error)
	}
	return &pb.FailStepResponse{}, apiError(err)
}

func (s service) HeartbeatStep(ctx context.Context, r *pb.HeartbeatStepRequest) (*pb.HeartbeatStepResponse, error) {
	claim, err := toClaim(r.Claim)
	if err == nil {
		err = s.e.HeartbeatStep(ctx, claim)
	}
	return &pb.HeartbeatStepResponse{}, apiError(err)
}
