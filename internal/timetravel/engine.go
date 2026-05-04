// Package timetravel implements the core rewind / fork mechanic.
//
// The Rewind sequence:
//  1. Look up the checkpoint at target_event_id  → get git commit + env
//  2. Call Temporal ResetWorkflowExecution       → new run from that event
//  3. git checkout <snapshot-commit>             → sync filesystem to history
//  4. Send HumanCorrection Signal to new run     → steer agent at pause point
//  5. Write TimelineFork record to DB            → immutable audit trail
package timetravel

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"

	"github.com/google/uuid"
	"go.temporal.io/sdk/client"

	"github.com/AvineshTripathi/lemnis/pkg/types"
)

// Ensure these imports are used (they're referenced in resetWorkflow below)
var _ = common.WorkflowExecution{}
var _ = workflowservice.ResetWorkflowExecutionRequest{}

// Engine implements types.TimeTravelEngine.
type Engine struct {
	temporalClient client.Client
	store          types.CheckpointStore
	workDir        string // git workspace root
	namespace      string // Temporal namespace
}

// New creates a new time-travel Engine.
func New(tc client.Client, store types.CheckpointStore, workDir, namespace string) *Engine {
	return &Engine{
		temporalClient: tc,
		store:          store,
		workDir:        workDir,
		namespace:      namespace,
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// Rewind — the main time-travel operation
// ─────────────────────────────────────────────────────────────────────────────

// Rewind executes the full time-travel sequence:
//
//  1. Validates the target checkpoint exists.
//  2. Resets the Temporal workflow to that event ID (new run, same history).
//  3. Syncs the git workspace to the snapshot commit.
//  4. Injects the human correction via Temporal Signal.
//  5. Records the fork in the audit DB.
func (e *Engine) Rewind(
	workflowID, runID string,
	targetEventID int64,
	correction types.HumanCorrection,
) (*types.TimelineFork, error) {

	ctx := context.Background()

	// ── Step 1: Validate checkpoint exists ───────────────────────────────────
	cp, err := e.store.Get(workflowID, targetEventID)
	if err != nil {
		return nil, fmt.Errorf("Rewind: checkpoint lookup failed: %w", err)
	}
	if cp == nil {
		return nil, fmt.Errorf("Rewind: no checkpoint found for workflow=%s event=%d", workflowID, targetEventID)
	}
	// Guard: TemporalEventID is 0 for checkpoints created before this fix was
	// deployed. Without a real WorkflowTaskCompleted event ID the Temporal reset
	// will always be rejected by the server.
	if cp.TemporalEventID == 0 {
		return nil, fmt.Errorf(
			"Rewind: checkpoint at event=%d has no temporal_event_id recorded \n"+
				"(this happens for runs created before the fix was deployed).\n"+
				"Start a fresh run and use that workflow_id instead",
			targetEventID,
		)
	}

	// ── Step 2: Temporal Reset — creates new run from the WorkflowTask boundary ─
	// IMPORTANT: We use cp.TemporalEventID (a WorkflowTaskCompleted event ID
	// from Temporal's internal history), NOT targetEventID (our app counter).
	// These are completely different numbering spaces.
	newRunID, err := e.resetWorkflow(ctx, workflowID, runID, cp.TemporalEventID)
	if err != nil {
		return nil, fmt.Errorf("Rewind: temporal reset failed: %w", err)
	}

	// ── Step 3: State Sync — restore filesystem to the snapshot ──────────────
	if cp.GitCommit != "" && cp.GitCommit != "unknown" {
		if err := e.gitCheckout(cp.GitCommit); err != nil {
			// Non-fatal: log and continue. The workflow is already rewound.
			fmt.Printf("WARN: Rewind: git checkout failed (continuing): %v\n", err)
		}
	}

	// Restore environment variables from the checkpoint
	// In a real system this would write to a .env file or use direnv
	_ = cp.EnvState // TODO: apply env state restoration

	// ── Step 4: Inject human correction via Signal ────────────────────────────
	// The replayed workflow will pause at the corrected step and wait for
	// this signal before proceeding, effectively replacing the bad action.
	if err := e.sendCorrectionSignal(ctx, workflowID, newRunID, correction); err != nil {
		return nil, fmt.Errorf("Rewind: signal injection failed: %w", err)
	}

	// ── Step 5: Record the fork for audit trail ───────────────────────────────
	fork := types.TimelineFork{
		ID:                  uuid.NewString(),
		OriginalWorkflowID:  workflowID,
		OriginalRunID:       runID,
		NewWorkflowID:       workflowID, // same workflow ID, new run ID
		NewRunID:            newRunID,
		BranchedFromEventID: targetEventID,
		Correction:          correction.CorrectedStep,
		Operator:            correction.Operator,
		CreatedAt:           time.Now(),
	}

	if err := e.store.RecordFork(fork); err != nil {
		// Non-fatal: the rewind succeeded, just the audit record failed
		fmt.Printf("WARN: Rewind: fork record failed (continuing): %v\n", err)
	}

	return &fork, nil
}

// ─────────────────────────────────────────────────────────────────────────────
// Private helpers
// ─────────────────────────────────────────────────────────────────────────────

// resetWorkflow calls Temporal's ResetWorkflowExecution API.
// Returns the new run ID of the forked workflow.
//
// Temporal's reset creates a brand-new run that replays history up to
// (but NOT including) the given DecisionFinishEventId. All events after
// that point are discarded — that is the "rewind."
func (e *Engine) resetWorkflow(ctx context.Context, workflowID, runID string, eventID int64) (string, error) {
	// The Temporal Go SDK's ResetWorkflowExecution wraps the raw gRPC service.
	// We call via WorkflowService() to get full control over the request.
	resp, err := e.temporalClient.WorkflowService().ResetWorkflowExecution(
		ctx,
		&workflowservice.ResetWorkflowExecutionRequest{
			Namespace: e.namespace,
			WorkflowExecution: &common.WorkflowExecution{
				WorkflowId: workflowID,
				RunId:      runID,
			},
			Reason:                    fmt.Sprintf("time-travel rewind to event %d", eventID),
			WorkflowTaskFinishEventId: eventID,
			RequestId:                 fmt.Sprintf("%s-%d-rewind", workflowID, eventID),
		},
	)
	if err != nil {
		return "", fmt.Errorf("resetWorkflow: %w", err)
	}
	return resp.RunId, nil
}

// gitCheckout restores the workspace to the given git ref (commit hash or tag).
func (e *Engine) gitCheckout(ref string) error {
	cmd := exec.Command("git", "checkout", "--force", ref)
	cmd.Dir = e.workDir
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("git checkout %s: %w\n%s", ref, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// sendCorrectionSignal sends the HumanCorrection signal to the newly forked run.
// The workflow's signal handler will inject this into the agent's context window
// at the next step, overriding the previous hallucination.
func (e *Engine) sendCorrectionSignal(ctx context.Context, workflowID, runID string, correction types.HumanCorrection) error {
	return e.temporalClient.SignalWorkflow(ctx, workflowID, runID, types.SignalHumanCorrection, correction)
}
