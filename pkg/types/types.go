// Package types defines the core domain types for the Lemnis
// Agentic Control Plane. All layers depend on this package — it has
// zero internal imports to avoid circular dependencies.
package types

import "time"

// ─────────────────────────────────────────────────────────────────────────────
// Enums
// ─────────────────────────────────────────────────────────────────────────────

// ActionType enumerates every side-effecting operation an agent can emit.
// The interceptor routes each type to the correct Activity executor.
type ActionType string

const (
	ActionCodeExec   ActionType = "code_exec"   // Run code in a sandbox
	ActionAPICall    ActionType = "api_call"     // Outbound HTTP request
	ActionFileWrite  ActionType = "file_write"   // Write/modify a file on disk
	ActionWebSearch  ActionType = "web_search"   // External search query
	ActionGitCommit  ActionType = "git_commit"   // Commit current state as snapshot
	ActionGitCheckout ActionType = "git_checkout" // Restore to a prior snapshot
)

// StepType classifies each step in the ReAct agent loop.
type StepType string

const (
	StepThink   StepType = "THINK"   // LLM reasoning / chain-of-thought
	StepAct     StepType = "ACT"     // Intent emission
	StepObserve StepType = "OBSERVE" // Tool output ingestion
	StepHITL    StepType = "HITL"    // Human correction injected
)

// WorkflowStatus mirrors Temporal's run lifecycle for our REST API.
type WorkflowStatus string

const (
	StatusRunning   WorkflowStatus = "RUNNING"
	StatusPaused    WorkflowStatus = "PAUSED"
	StatusCompleted WorkflowStatus = "COMPLETED"
	StatusFailed    WorkflowStatus = "FAILED"
	StatusCancelled WorkflowStatus = "CANCELLED"
)

// ─────────────────────────────────────────────────────────────────────────────
// Core Domain Types
// ─────────────────────────────────────────────────────────────────────────────

// Intent is the structured output the agent emits when it wants to act.
// The agent NEVER calls tools directly — it emits an Intent and the
// interceptor routes it through a Temporal Activity.
type Intent struct {
	ID         string         `json:"id"`
	WorkflowID string         `json:"workflow_id"`
	EventID    int64          `json:"event_id"`
	ActionType ActionType     `json:"action_type"`
	Payload    map[string]any `json:"payload"` // action-specific parameters
	Timestamp  time.Time      `json:"timestamp"`
}

// ActionResult holds the deterministic output of executing an Intent.
// When Temporal replays past steps, Activities return a cached ActionResult
// (Cached=true) rather than re-calling LLMs or external APIs.
type ActionResult struct {
	IntentID  string    `json:"intent_id"`
	EventID   int64     `json:"event_id"`
	Output    string    `json:"output"`
	Error     string    `json:"error,omitempty"`
	Cached    bool      `json:"cached"` // true during deterministic replay
	Timestamp time.Time `json:"timestamp"`
}

// AgentStep is a single unit in the agent's execution log.
// Persisted in the checkpoint store with its parent EventID so that
// the timeline can be reconstructed at any point.
type AgentStep struct {
	EventID   int64          `json:"event_id"`
	StepType  StepType       `json:"step_type"`
	Content   string         `json:"content"`
	Metadata  map[string]any `json:"metadata,omitempty"`
	Timestamp time.Time      `json:"timestamp"`
}

// Checkpoint is an immutable snapshot of the world at a given EventID.
// Stores the git commit hash for the codebase, environment variables,
// and the agent's full step history up to that point.
//
// TemporalEventID is the Temporal-internal WorkflowTaskCompleted event ID at
// the time of the checkpoint. This is the ID that Temporal's
// ResetWorkflowExecution API actually requires — it is completely separate
// from our application-level EventID counter.
type Checkpoint struct {
	WorkflowID      string            `json:"workflow_id"`
	RunID           string            `json:"run_id"`
	EventID         int64             `json:"event_id"`          // our app counter
	TemporalEventID int64             `json:"temporal_event_id"` // Temporal WorkflowTaskCompleted ID
	GitCommit       string            `json:"git_commit"`        // tagged as tt/event/{event_id}
	EnvState        map[string]string `json:"env_state"`
	AgentSteps      []AgentStep       `json:"agent_steps"`
	CreatedAt       time.Time         `json:"created_at"`
}

// HumanCorrection is the payload injected via a Temporal Signal when an
// operator wants to override the agent's next action mid-flight.
type HumanCorrection struct {
	TargetEventID int64  `json:"target_event_id"` // the step being corrected
	CorrectedStep string `json:"corrected_step"`  // the override content
	Operator      string `json:"operator"`
	Reason        string `json:"reason"`
}

// TimelineFork records every rewind operation for full audit traceability.
// The "original" workflow is the one that was rewound; the "new" workflow
// is the freshly forked run that continues with the correction applied.
type TimelineFork struct {
	ID                   string    `json:"id"`
	OriginalWorkflowID   string    `json:"original_workflow_id"`
	OriginalRunID        string    `json:"original_run_id"`
	NewWorkflowID        string    `json:"new_workflow_id"`
	NewRunID             string    `json:"new_run_id,omitempty"`
	BranchedFromEventID  int64     `json:"branched_from_event_id"`
	Correction           string    `json:"correction"`
	Operator             string    `json:"operator,omitempty"`
	CreatedAt            time.Time `json:"created_at"`
}

// WorkflowRun is the summary view returned by the REST API.
type WorkflowRun struct {
	WorkflowID string         `json:"workflow_id"`
	RunID      string         `json:"run_id"`
	Status     WorkflowStatus `json:"status"`
	StartedAt  time.Time      `json:"started_at"`
	Steps      []AgentStep    `json:"steps,omitempty"`
	Forks      []TimelineFork `json:"forks,omitempty"`
}

// ─────────────────────────────────────────────────────────────────────────────
// Temporal Signal & Query Names (shared constants)
// ─────────────────────────────────────────────────────────────────────────────

const (
	SignalHumanCorrection = "human_correction" // inject HITL override
	SignalPause           = "pause"            // pause execution at next step
	SignalResume          = "resume"           // resume paused workflow

	QueryGetState    = "get_state"    // returns current WorkflowState
	QueryGetTimeline = "get_timeline" // returns []AgentStep
)

// ─────────────────────────────────────────────────────────────────────────────
// Temporal Workflow Input / Output
// ─────────────────────────────────────────────────────────────────────────────

// AgentWorkflowInput is passed when starting a new agent workflow.
type AgentWorkflowInput struct {
	AgentID    string         `json:"agent_id"`
	Task       string         `json:"task"`        // the goal / system prompt
	MaxSteps   int            `json:"max_steps"`   // circuit breaker
	Config     map[string]any `json:"config"`      // model, temperature, tools...
}

// AgentWorkflowOutput is the final result written to Temporal on completion.
type AgentWorkflowOutput struct {
	FinalAnswer string      `json:"final_answer"`
	Steps       []AgentStep `json:"steps"`
	TotalSteps  int         `json:"total_steps"`
}

// ─────────────────────────────────────────────────────────────────────────────
// Interfaces
// ─────────────────────────────────────────────────────────────────────────────

// CheckpointStore defines the persistence contract for snapshots and caches.
// Backed by Postgres in production; easily swappable to any store in tests.
type CheckpointStore interface {
	Save(cp Checkpoint) error
	Get(workflowID string, eventID int64) (*Checkpoint, error)
	Latest(workflowID string) (*Checkpoint, error)

	CacheAction(workflowID string, eventID int64, result ActionResult) error
	GetCachedAction(workflowID string, eventID int64) (*ActionResult, bool)

	RecordFork(fork TimelineFork) error
	ListForks(workflowID string) ([]TimelineFork, error)
}

// TimeTravelEngine defines the contract for the rewind / fork operation.
type TimeTravelEngine interface {
	// Rewind kills the current workflow run, creates a new run from a prior
	// checkpoint, syncs the git environment, and injects the correction signal.
	Rewind(workflowID, runID string, targetEventID int64, correction HumanCorrection) (*TimelineFork, error)
}
