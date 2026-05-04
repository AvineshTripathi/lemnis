// Package workflow contains the Temporal Workflow that IS the agent.
//
// Architecture note:
//
//	The agent's "brain" (LLM) is fully decoupled from execution.
//	This workflow orchestrates the ReAct loop — it never calls tools
//	directly. Instead it schedules Activities and listens for Signals.
//
// Temporal guarantees this workflow is durable: crashes, restarts, and
// deploys don't lose state. The event history IS the audit ledger.
package workflow

import (
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/AvineshTripathi/lemnis/pkg/types"
)

// Activity function name constants — used to call registered activities.
// These must match the names used when registering in the worker.
const (
	activityLLM        = "LLMActivity"
	activityAction     = "ActionActivity"
	activityCheckpoint = "CheckpointActivity"
)

const (
	// TaskQueue is the Temporal task queue name all workers must poll.
	TaskQueue = "time-traveler-agent"

	defaultMaxSteps  = 20
	activityTimeout  = 5 * time.Minute
	heartbeatTimeout = 30 * time.Second
)

// ─────────────────────────────────────────────────────────────────────────────
// Workflow state (held in memory by the Temporal worker, replayed on crash)
// ─────────────────────────────────────────────────────────────────────────────

// workflowState is the mutable in-memory state for a single agent run.
// Temporal serialises this during replay automatically via its history.
type workflowState struct {
	Steps      []types.AgentStep
	Paused     bool
	Correction *types.HumanCorrection // set when a HITL signal arrives
}

// ─────────────────────────────────────────────────────────────────────────────
// AgentWorkflow — the durable ReAct loop
// ─────────────────────────────────────────────────────────────────────────────

// AgentWorkflow is the main Temporal Workflow function.
// Register it with: workflow.Register(AgentWorkflow)
func AgentWorkflow(ctx workflow.Context, input types.AgentWorkflowInput) (*types.AgentWorkflowOutput, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("AgentWorkflow started", "agent_id", input.AgentID, "task", input.Task)

	if input.MaxSteps == 0 {
		input.MaxSteps = defaultMaxSteps
	}

	state := &workflowState{}

	// ── Register Signal handlers ─────────────────────────────────────────────

	// HITL correction: operator injects override mid-flight
	correctionCh := workflow.GetSignalChannel(ctx, types.SignalHumanCorrection)

	// Pause / Resume controls
	pauseCh := workflow.GetSignalChannel(ctx, types.SignalPause)
	resumeCh := workflow.GetSignalChannel(ctx, types.SignalResume)

	// ── Register Query handlers ──────────────────────────────────────────────

	_ = workflow.SetQueryHandler(ctx, types.QueryGetState, func() (*workflowState, error) {
		return state, nil
	})

	_ = workflow.SetQueryHandler(ctx, types.QueryGetTimeline, func() ([]types.AgentStep, error) {
		return state.Steps, nil
	})

	// ── Activity options (shared) ────────────────────────────────────────────
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: activityTimeout,
		HeartbeatTimeout:    heartbeatTimeout,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts:    3,
			BackoffCoefficient: 2.0,
		},
	}
	actCtx := workflow.WithActivityOptions(ctx, ao)

	// ── ReAct Loop ───────────────────────────────────────────────────────────

	var finalAnswer string

	// eventID is a simple monotonic step counter.
	// We use this as a stable key for checkpoint and action cache lookups.
	// In a production build you'd correlate this with Temporal's actual
	// DecisionTaskCompleted event IDs via DescribeWorkflowExecution.
	var currentEventID int64
	eventID := func() int64 {
		currentEventID++
		return currentEventID
	}
	wfID := workflow.GetInfo(ctx).WorkflowExecution.ID
	wfRunID := workflow.GetInfo(ctx).WorkflowExecution.RunID

	// ── 0. Initial Checkpoint (enables rewinding to start) ──────────────────
	initCP := CheckpointActivityInput{
		WorkflowID: wfID,
		RunID:      wfRunID,
		EventID:    1,
		Steps:      []types.AgentStep{},
	}
	_ = workflow.ExecuteActivity(actCtx, activityCheckpoint, initCP).Get(ctx, nil)

	for step := 0; step < input.MaxSteps; step++ {
		// ── 1. Drain pause signal before each step ───────────────────────────
		pauseCh.ReceiveAsync(nil)
		if state.Paused {
			logger.Info("Workflow paused, waiting for resume signal")
			resumeCh.Receive(ctx, nil)
			state.Paused = false
			logger.Info("Workflow resumed")
		}
		// ── 2. Check if a HITL correction arrived ────────────────────────────
		var correction types.HumanCorrection
		if correctionCh.ReceiveAsync(&correction) {
			logger.Info("HITL correction received", "operator", correction.Operator, "reason", correction.Reason)
			state.Correction = &correction
			correctionStep := types.AgentStep{
				EventID:   eventID(),
				StepType:  types.StepHITL,
				Content:   fmt.Sprintf("[CORRECTION] %s — %s", correction.Operator, correction.CorrectedStep),
				Timestamp: workflow.Now(ctx),
			}
			state.Steps = append(state.Steps, correctionStep)
		}

		// ── 3. THINK: Call LLM to generate next thought/action ───────────────
		thinkInput := LLMActivityInput{
			WorkflowID:          wfID,
			EventID:             eventID(),
			Task:                input.Task,
			ConversationHistory: state.Steps,
			Correction:          state.Correction,
			Config:              input.Config,
		}

		var thinkOutput LLMActivityOutput
		err := workflow.ExecuteActivity(actCtx, activityLLM, thinkInput).Get(ctx, &thinkOutput)
		if err != nil {
			return nil, fmt.Errorf("LLM activity failed at step %d: %w", step, err)
		}

		thinkStep := types.AgentStep{
			EventID:   eventID(),
			StepType:  types.StepThink,
			Content:   thinkOutput.Thought,
			Timestamp: workflow.Now(ctx),
		}
		state.Steps = append(state.Steps, thinkStep)

		// Clear correction after it's been consumed into the context window
		state.Correction = nil

		// ── 4. Check for final answer (agent decides it's done) ───────────────
		if thinkOutput.FinalAnswer != "" {
			finalAnswer = thinkOutput.FinalAnswer
			logger.Info("Agent reached final answer", "steps", step+1)
			break
		}

		// ── 5. ACT: Route the intent through the interceptor ─────────────────
		if thinkOutput.Intent == nil {
			logger.Warn("LLM produced no intent and no final answer — skipping step", "step", step)
			continue
		}

		actStep := types.AgentStep{
			EventID:   eventID(),
			StepType:  types.StepAct,
			Content:   fmt.Sprintf("[%s] %v", thinkOutput.Intent.ActionType, thinkOutput.Intent.Payload),
			Timestamp: workflow.Now(ctx),
		}
		state.Steps = append(state.Steps, actStep)

		// ── 6. EXECUTE: Run the action as a Temporal Activity ────────────────
		actionInput := ActionActivityInput{
			Intent:     *thinkOutput.Intent,
			WorkflowID: wfID,
			EventID:    eventID(),
		}

		var actionResult types.ActionResult
		err = workflow.ExecuteActivity(actCtx, activityAction, actionInput).Get(ctx, &actionResult)
		if err != nil {
			var appErr *temporal.ApplicationError
			if errors.As(err, &appErr) && appErr.NonRetryable() {
				return nil, fmt.Errorf("action %s failed permanently at step %d: %w", thinkOutput.Intent.ActionType, step, err)
			}
			return nil, fmt.Errorf("action activity failed at step %d: %w", step, err)
		}

		// ── 7. OBSERVE: Feed tool output back into the agent's context ────────
		observeStep := types.AgentStep{
			EventID:   eventID(),
			StepType:  types.StepObserve,
			Content:   actionResult.Output,
			Metadata:  map[string]any{"cached": actionResult.Cached, "intent_id": actionResult.IntentID},
			Timestamp: workflow.Now(ctx),
		}
		state.Steps = append(state.Steps, observeStep)

		// ── 8. Checkpoint: snapshot state after each successful step ──────────
		checkpointInput := CheckpointActivityInput{
			WorkflowID: wfID,
			RunID:      wfRunID,
			EventID:    eventID(),
			Steps:      state.Steps,
		}
		// Fire-and-forget checkpoint (non-critical path)
		_ = workflow.ExecuteActivity(actCtx, activityCheckpoint, checkpointInput).Get(ctx, nil)
	}

	if finalAnswer == "" {
		finalAnswer = "Agent reached max steps without a final answer."
	}

	return &types.AgentWorkflowOutput{
		FinalAnswer: finalAnswer,
		Steps:       state.Steps,
		TotalSteps:  len(state.Steps),
	}, nil
}

// ─────────────────────────────────────────────────────────────────────────────
// Activity I/O types (defined here for co-location with the workflow)
// ─────────────────────────────────────────────────────────────────────────────

// LLMActivityInput is the payload sent to the LLM activity on every THINK step.
type LLMActivityInput struct {
	WorkflowID          string                 `json:"workflow_id"`
	EventID             int64                  `json:"event_id"`
	Task                string                 `json:"task"`
	ConversationHistory []types.AgentStep      `json:"conversation_history"`
	Correction          *types.HumanCorrection `json:"correction,omitempty"`
	Config              map[string]any         `json:"config"`
}

// LLMActivityOutput is what the LLM returns after reasoning.
// If FinalAnswer is non-empty the workflow terminates. Otherwise Intent is set.
type LLMActivityOutput struct {
	Thought     string        `json:"thought"`
	Intent      *types.Intent `json:"intent,omitempty"`
	FinalAnswer string        `json:"final_answer,omitempty"`
}

// ActionActivityInput wraps the intent for the generic action executor.
type ActionActivityInput struct {
	Intent     types.Intent `json:"intent"`
	WorkflowID string       `json:"workflow_id"`
	EventID    int64        `json:"event_id"`
}

// CheckpointActivityInput carries the current step list to be persisted.
type CheckpointActivityInput struct {
	WorkflowID string            `json:"workflow_id"`
	RunID      string            `json:"run_id"`
	EventID    int64             `json:"event_id"`
	Steps      []types.AgentStep `json:"steps"`
}
