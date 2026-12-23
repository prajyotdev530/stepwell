// Package history defines what is stored in the events table. The engine writes these
// payloads and the SDK reads them during replay.
package history

import (
	"encoding/json"
	"time"
)

const (
	WorkflowStarted   = "WorkflowStarted"
	StepScheduled     = "StepScheduled"
	StepCompleted     = "StepCompleted"
	StepFailed        = "StepFailed"
	TimerStarted      = "TimerStarted"
	TimerFired        = "TimerFired"
	SignalWaitStarted = "SignalWaitStarted"
	SignalReceived    = "SignalReceived"
	CancelRequested   = "CancelRequested"
	WorkflowCompleted = "WorkflowCompleted"
	WorkflowFailed    = "WorkflowFailed"
	WorkflowCancelled = "WorkflowCancelled"
)

const (
	MaxPayload  = 256 << 10
	MaxEvents   = 10_000
	WarnEvents  = 5_000
	MaxAttempts = 1<<31 - 1 // retry forever
)

type Error struct {
	Message      string `json:"message"`
	NonRetryable bool   `json:"non_retryable,omitempty"`
}

type Started struct {
	Type  string          `json:"type"`
	Input json.RawMessage `json:"input"`
}

type Scheduled struct {
	Name        string          `json:"name"`
	Input       json.RawMessage `json:"input"`
	MaxAttempts int32           `json:"max_attempts"`
}

// Outcome is the payload of StepCompleted and StepFailed.
type Outcome struct {
	Result    json.RawMessage `json:"result,omitempty"`
	Error     *Error          `json:"error,omitempty"`
	Attempt   int32           `json:"attempt"`
	WorkerID  string          `json:"worker_id,omitempty"`
	ClaimedAt *time.Time      `json:"claimed_at,omitempty"`
	// LastError is why the attempt before this one ended.
	LastError json.RawMessage `json:"last_error,omitempty"`
}

type Timer struct {
	Millis int64 `json:"millis"`
}

type SignalWait struct {
	Name   string `json:"name"`
	Millis *int64 `json:"millis,omitempty"`
}

type Signal struct {
	Name    string          `json:"name"`
	Payload json.RawMessage `json:"payload"`
}

type Closed struct {
	Result json.RawMessage `json:"result,omitempty"`
	Error  *Error          `json:"error,omitempty"`
}
