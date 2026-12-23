package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	pb "github.com/prajyotdev530/stepwell/gen/stepwell/v1"
	"github.com/prajyotdev530/stepwell/gen/stepwell/v1/stepwellv1connect"
	"github.com/prajyotdev530/stepwell/internal/history"
	sw "github.com/prajyotdev530/stepwell/sdk"
)

const usage = `usage:
  stepwell server
  stepwell start -type loan_approval.v1 -queue loans -id loan-1 '{"id":"loan-1"}'
  stepwell inspect loan-1
  stepwell signal [-signal-id ID] loan-1 approval '{"approved":true}'
  stepwell cancel loan-1

Every command needs STEPWELL_TOKEN. All but server use STEPWELL_SERVER, a comma-separated list of URLs`

func client() stepwellv1connect.StepwellServiceClient {
	return sw.NewClient(os.Getenv("STEPWELL_TOKEN"), strings.Split(env("STEPWELL_SERVER", "http://127.0.0.1:8233"), ",")...)
}

func command(ctx context.Context, name string, args []string) error {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	typ := flags.String("type", "", "workflow type (start)")
	queue := flags.String("queue", "", "queue (start)")
	id := flags.String("id", "", "workflow ID (start)")
	signalID := flags.String("signal-id", "", "repeats with the same ID count once (signal); random if unset")
	if err := flags.Parse(args); err != nil {
		return err
	}
	args = flags.Args()
	switch {
	case name == "start" && len(args) == 1:
		res, err := client().StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowId: *id, Type: *typ, Queue: *queue, Input: args[0]})
		if err != nil {
			return err
		}
		fmt.Printf("%s is %s (run %s)\n", res.Run.WorkflowId, res.Run.Status, res.Run.RunId)
		return nil
	case name == "inspect" && len(args) == 1:
		return inspect(ctx, args[0])
	case name == "signal" && len(args) == 3:
		if *signalID == "" {
			*signalID = rand.Text()
		}
		_, err := client().SignalWorkflow(ctx, &pb.SignalWorkflowRequest{WorkflowId: args[0], Name: args[1], SignalId: *signalID, Payload: args[2]})
		return err
	case name == "cancel" && len(args) == 1:
		_, err := client().CancelWorkflow(ctx, &pb.CancelWorkflowRequest{WorkflowId: args[0]})
		return err
	}
	return errors.New(usage)
}

func inspect(ctx context.Context, id string) error {
	c := client()
	res, err := c.GetRun(ctx, &pb.GetRunRequest{WorkflowId: id})
	if err != nil {
		return err
	}
	hist, err := c.GetHistory(ctx, &pb.GetHistoryRequest{WorkflowId: id})
	if err != nil {
		return err
	}
	fmt.Printf("%s  %s  %s\n", res.Run.WorkflowId, res.Run.Type, res.Run.Status)
	began := res.Run.CreatedAt.AsTime()
	names := map[int64]string{}
	for _, e := range hist.Events {
		fmt.Printf("%4d %8.1fs  %-18s %s\n", e.Seq, e.CreatedAt.AsTime().Sub(began).Seconds(), e.Type, describe(e, names))
	}
	for _, s := range res.PendingSteps {
		where := "waiting for a worker"
		if s.WorkerId != "" {
			where = "on " + s.WorkerId
		}
		fmt.Printf("now: %s attempt %d %s", s.Name, s.Attempt, where)
		if s.LastError != "" {
			fmt.Printf(" (before: %s)", s.LastError)
		}
		fmt.Println()
	}
	if res.Run.Result != "" {
		fmt.Println("result:", res.Run.Result)
	}
	if res.Run.Error != "" {
		fmt.Println("error:", res.Run.Error)
	}
	return nil
}

func describe(e *pb.Event, names map[int64]string) string {
	var p struct {
		Name string `json:"name"`
		history.Outcome
	}
	if json.Unmarshal([]byte(e.Payload), &p) != nil {
		return ""
	}
	if p.Name != "" {
		if e.CommandId > 0 {
			names[e.CommandId] = p.Name
		}
		return p.Name
	}
	if p.Attempt == 0 {
		return names[e.CommandId]
	}
	line := fmt.Sprintf("%s attempt %d on %s", names[e.CommandId], p.Attempt, p.WorkerID)
	var before history.Error
	if len(p.LastError) > 0 && json.Unmarshal(p.LastError, &before) == nil {
		line += " (before: " + before.Message + ")"
	}
	if p.Error != nil {
		line += ": " + p.Error.Message
	}
	return line
}
