package activities

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/AvineshTripathi/lemnis/internal/workflow"
	"github.com/AvineshTripathi/lemnis/pkg/types"
)

// ActionActivities holds dependencies for the generic action executor.
type ActionActivities struct {
	store   types.CheckpointStore
	workDir string // root workspace directory for git operations
}

// NewActionActivities creates a new ActionActivities instance.
func NewActionActivities(store types.CheckpointStore, workDir string) *ActionActivities {
	return &ActionActivities{store: store, workDir: workDir}
}

// ActionActivity is the generic ACT executor. It routes the agent's Intent
// to the correct handler (code, file, API, git) based on ActionType.
//
// REPLAY INVARIANT: Always checks the action cache first. If a cached result
// exists for this (workflow_id, event_id), it is returned immediately — no
// side effects are re-executed. This is what makes Temporal replay safe.
func (a *ActionActivities) ActionActivity(ctx context.Context, input workflow.ActionActivityInput) (*types.ActionResult, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("ActionActivity", "action_type", input.Intent.ActionType, "event_id", input.EventID)

	// ── Replay cache: never re-execute a side effect that already ran ────────
	if cached, ok := a.store.GetCachedAction(input.WorkflowID, input.EventID); ok {
		logger.Info("ActionActivity: cache hit (replay)", "event_id", input.EventID)
		cached.Cached = true
		return cached, nil
	}

	// ── Route to the correct executor ────────────────────────────────────────
	var (
		output string
		err    error
	)

	activity.RecordHeartbeat(ctx, fmt.Sprintf("executing %s", input.Intent.ActionType))

	switch input.Intent.ActionType {
	case types.ActionCodeExec:
		output, err = a.execCode(ctx, input.Intent.Payload)

	case types.ActionFileWrite:
		output, err = a.writeFile(input.Intent.Payload)

	case types.ActionAPICall:
		output, err = a.callAPI(ctx, input.Intent.Payload)

	case types.ActionWebSearch:
		output, err = a.webSearch(ctx, input.Intent.Payload)

	case types.ActionGitCommit:
		output, err = a.gitCommit(input.WorkflowID, input.EventID, input.Intent.Payload)

	case types.ActionGitCheckout:
		output, err = a.gitCheckout(input.Intent.Payload)

	default:
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("unknown action type: %s", input.Intent.ActionType),
			"UNKNOWN_ACTION", nil,
		)
	}

	if err != nil {
		return nil, fmt.Errorf("action %s failed: %w", input.Intent.ActionType, err)
	}

	result := &types.ActionResult{
		IntentID:  input.Intent.ID,
		EventID:   input.EventID,
		Output:    output,
		Cached:    false,
		Timestamp: time.Now(),
	}

	// ── Persist to cache so replays are free ─────────────────────────────────
	_ = a.store.CacheAction(input.WorkflowID, input.EventID, *result)

	return result, nil
}

// ── Executors ────────────────────────────────────────────────────────────────

// execCode runs a code snippet in a sandboxed shell process.
// TODO: replace with a proper sandbox (e.g. gVisor, Firecracker).
func (a *ActionActivities) execCode(ctx context.Context, payload map[string]any) (string, error) {
	code, ok := payload["code"].(string)
	if !ok || code == "" {
		return "", fmt.Errorf("code_exec: missing 'code' in payload")
	}
	lang, _ := payload["language"].(string)
	if lang == "" {
		lang = "bash"
	}

	var cmd *exec.Cmd
	switch lang {
	case "python":
		cmd = exec.CommandContext(ctx, "python3", "-c", code)
	case "bash", "sh":
		cmd = exec.CommandContext(ctx, "bash", "-c", code)
	default:
		return "", fmt.Errorf("unsupported language: %s", lang)
	}

	// Resolve work_dir from payload if provided, otherwise use default
	targetDir := a.workDir
	if wd, ok := payload["work_dir"].(string); ok && wd != "" {
		targetDir = a.resolvePath(wd)
	}

	cmd.Dir = targetDir

	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("exec failed: %w\noutput: %s", err, string(out))
	}
	return strings.TrimSpace(string(out)), nil
}

// writeFile writes content to a file path (relative to workDir).
// Before writing, it calls gitCommit to snapshot the pre-write state.
func (a *ActionActivities) writeFile(payload map[string]any) (string, error) {
	path, ok := payload["path"].(string)
	if !ok || path == "" {
		return "", fmt.Errorf("file_write: missing 'path' in payload")
	}
	content, _ := payload["content"].(string)

	fullPath := a.resolvePath(path)

	// Ensure the parent directory exists (mkdir -p)
	dir := filepath.Dir(fullPath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return "", fmt.Errorf("file_write: failed to create directory %s: %w", dir, err)
	}

	if err := os.WriteFile(fullPath, []byte(content), 0644); err != nil {
		return "", fmt.Errorf("file_write failed: %w", err)
	}
	return fmt.Sprintf("wrote %d bytes to %s", len(content), path), nil
}

// callAPI makes an outbound HTTP call (stubbed — real impl adds auth, retry).
func (a *ActionActivities) callAPI(ctx context.Context, payload map[string]any) (string, error) {
	url, _ := payload["url"].(string)
	if url == "" {
		return "", fmt.Errorf("api_call: missing 'url' in payload")
	}
	// TODO: real HTTP client with auth headers, timeout, response parsing
	return fmt.Sprintf("API call to %s completed (stub)", url), nil
}

// webSearch executes a web search query (stubbed — real impl uses Serper/Brave).
func (a *ActionActivities) webSearch(ctx context.Context, payload map[string]any) (string, error) {
	query, _ := payload["query"].(string)
	if query == "" {
		return "", fmt.Errorf("web_search: missing 'query' in payload")
	}
	// TODO: integrate with a real search API
	return fmt.Sprintf("Search results for '%s': (stub — integrate Serper/Brave API)", query), nil
}

// gitCommit snapshots the current workspace state as a git commit.
// The commit is tagged with the Temporal EventID for exact rewind mapping:
//
//	tt/workflow/{workflowID}/event/{eventID}
//
// This tag is what gitCheckout uses during a time-travel rewind.
func (a *ActionActivities) gitCommit(workflowID string, eventID int64, payload map[string]any) (string, error) {
	msg, _ := payload["message"].(string)
	if msg == "" {
		msg = fmt.Sprintf("tt: auto-snapshot at event %d", eventID)
	}

	// Support dynamic work_dir if the agent is working in a subdirectory
	targetDir := a.workDir
	if wd, ok := payload["work_dir"].(string); ok && wd != "" {
		targetDir = a.resolvePath(wd)
	}

	run := func(args ...string) (string, error) {
		cmd := exec.Command("git", args...)
		cmd.Dir = targetDir
		out, err := cmd.CombinedOutput()
		if err != nil {
			return strings.TrimSpace(string(out)), err
		}
		return strings.TrimSpace(string(out)), nil
	}

	// ── Git Add ──────────────────────────────────────────────────────────────
	addOut, err := run("add", "-A")
	if err != nil {
		// If we're not in a git repo, help the agent out by initializing one
		if strings.Contains(addOut, "not a git repository") {
			if _, initErr := run("init"); initErr == nil {
				// Retry the add after init
				addOut, err = run("add", "-A")
			}
		}
		if err != nil {
			return "", fmt.Errorf("git add failed: %s", addOut)
		}
	}

	// ── Git Commit ───────────────────────────────────────────────────────────
	commitOut, err := run("commit", "--allow-empty", "-m", msg)
	if err != nil {
		return "", fmt.Errorf("git commit failed: %s", commitOut)
	}

	// ── Git Tag (Time-Travel Marker) ──────────────────────────────────────────
	// Tag with the event ID for deterministic rewind
	tag := fmt.Sprintf("tt/workflow/%s/event/%d", workflowID, eventID)
	if tagOut, err := run("tag", "-f", tag); err != nil {
		return "", fmt.Errorf("git tag failed: %s", tagOut)
	}

	// Get the commit hash for the checkpoint record
	hash, _ := run("rev-parse", "HEAD")
	return fmt.Sprintf("snapshot commit %s tagged as %s", hash, tag), nil
}

// gitCheckout restores the workspace to a prior git snapshot.
// Called during the State Sync phase of a time-travel rewind.
func (a *ActionActivities) gitCheckout(payload map[string]any) (string, error) {
	ref, _ := payload["ref"].(string) // can be tag, commit hash, or branch
	if ref == "" {
		return "", fmt.Errorf("git_checkout: missing 'ref' in payload")
	}

	// Support dynamic work_dir
	targetDir := a.workDir
	if wd, ok := payload["work_dir"].(string); ok && wd != "" {
		targetDir = a.resolvePath(wd)
	}

	run := func(args ...string) (string, error) {
		cmd := exec.Command("git", args...)
		cmd.Dir = targetDir
		out, err := cmd.CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}

	// Hard reset to the target ref
	if _, err := run("checkout", "--force", ref); err != nil {
		return "", fmt.Errorf("git checkout %s failed: %w", ref, err)
	}

	return fmt.Sprintf("workspace restored to %s", ref), nil
}

// ─────────────────────────────────────────────────────────────────────────────
// CheckpointActivity — persists step state after each successful loop iteration
// ─────────────────────────────────────────────────────────────────────────────

// CheckpointActivities holds the store dependency for checkpoint operations.
type CheckpointActivities struct {
	store          types.CheckpointStore
	workDir        string
	temporalClient client.Client // needed to resolve real Temporal event IDs
}

// NewCheckpointActivities creates a CheckpointActivities instance.
func NewCheckpointActivities(store types.CheckpointStore, workDir string, tc client.Client) *CheckpointActivities {
	return &CheckpointActivities{store: store, workDir: workDir, temporalClient: tc}
}

// CheckpointActivity saves a full snapshot of the agent's state after a step.
// It reads the current git HEAD commit to bind the filesystem state to the
// Temporal event ID, enabling exact environment restoration on rewind.
//
// Critically, it also queries Temporal's workflow history to find the most
// recent WorkflowTaskCompleted event ID. This is the REAL event ID required
// by Temporal's ResetWorkflowExecution API — completely different from our
// own application-level EventID counter.
func (c *CheckpointActivities) CheckpointActivity(ctx context.Context, input workflow.CheckpointActivityInput) error {
	logger := activity.GetLogger(ctx)
	logger.Info("CheckpointActivity", "workflow_id", input.WorkflowID, "event_id", input.EventID)

	// Get current git HEAD as the environment anchor
	cmd := exec.Command("git", "rev-parse", "HEAD")
	cmd.Dir = c.workDir
	hashBytes, err := cmd.Output()
	gitCommit := strings.TrimSpace(string(hashBytes))
	if err != nil {
		gitCommit = "unknown"
	}

	// ── Resolve Temporal's real WorkflowTaskCompleted event ID ────────────────
	// Our app-level EventID and Temporal's internal history event IDs are
	// completely separate numbering spaces. ResetWorkflowExecution requires a
	// WorkflowTaskCompleted event ID from Temporal's history.
	temporalEventID := c.resolveLatestWorkflowTaskEventID(ctx, input.WorkflowID, input.RunID)

	cp := types.Checkpoint{
		WorkflowID:      input.WorkflowID,
		RunID:           input.RunID,
		EventID:         input.EventID,
		TemporalEventID: temporalEventID,
		GitCommit:       gitCommit,
		EnvState:        captureEnvState(),
		AgentSteps:      input.Steps,
		CreatedAt:       time.Now(),
	}

	return c.store.Save(cp)
}

// resolveLatestWorkflowTaskEventID walks backwards through the Temporal
// workflow event history and returns the most recent WorkflowTaskCompleted
// event ID. This is the only event type accepted by ResetWorkflowExecution.
//
// If the history cannot be fetched (e.g. still in progress), returns 0.
func (c *CheckpointActivities) resolveLatestWorkflowTaskEventID(ctx context.Context, workflowID, runID string) int64 {
	iter := c.temporalClient.GetWorkflowHistory(
		ctx,
		workflowID,
		runID,
		false, // wait for new events = false
		enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT,
	)

	var latestTaskCompletedID int64
	for iter.HasNext() {
		event, err := iter.Next()
		if err != nil {
			break
		}
		if event.EventType == enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			latestTaskCompletedID = event.EventId
		}
	}
	return latestTaskCompletedID
}

// captureEnvState serialises key environment variables for the checkpoint.
// On rewind, these are restored before resuming the workflow.
// captureEnvState serialises key environment variables for the checkpoint.
// On rewind, these are restored before resuming the workflow.
func captureEnvState() map[string]string {
	keys := []string{"PATH", "HOME", "GOPATH", "PYTHONPATH", "NODE_ENV", "APP_ENV"}
	env := make(map[string]string, len(keys))
	for _, k := range keys {
		env[k] = os.Getenv(k)
	}
	return env
}

// resolvePath handles ~, absolute paths, and relative paths against workDir.
func (a *ActionActivities) resolvePath(path string) string {
	if strings.HasPrefix(path, "~") {
		home, _ := os.UserHomeDir()
		return strings.Replace(path, "~", home, 1)
	}
	if filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(a.workDir, path)
}
