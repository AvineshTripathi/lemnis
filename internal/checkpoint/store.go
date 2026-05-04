// Package checkpoint provides the Postgres-backed CheckpointStore implementation.
//
// Schema (see infra/init.sql):
//
//	checkpoints  (workflow_id, event_id PK) — immutable state snapshots
//	action_cache (workflow_id, event_id PK) — deterministic replay cache
//	timeline_forks                          — audit trail of every rewind
package checkpoint

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/AvineshTripathi/lemnis/pkg/types"
)

// Store implements types.CheckpointStore backed by PostgreSQL.
type Store struct {
	pool *pgxpool.Pool
}

// New creates a new Store connected to the given Postgres DSN.
// DSN example: "postgres://temporal:temporal@localhost:5432/temporal"
func New(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("checkpoint.New: connect failed: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("checkpoint.New: ping failed: %w", err)
	}
	return &Store{pool: pool}, nil
}

// Close releases all connections in the pool.
func (s *Store) Close() { s.pool.Close() }

// ─────────────────────────────────────────────────────────────────────────────
// Checkpoint operations
// ─────────────────────────────────────────────────────────────────────────────

// Save persists a Checkpoint. Uses INSERT ... ON CONFLICT DO NOTHING so that
// replaying an already-checkpointed event is a safe no-op.
func (s *Store) Save(cp types.Checkpoint) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	envJSON, err := json.Marshal(cp.EnvState)
	if err != nil {
		return fmt.Errorf("Save: marshal env_state: %w", err)
	}
	stepsJSON, err := json.Marshal(cp.AgentSteps)
	if err != nil {
		return fmt.Errorf("Save: marshal agent_steps: %w", err)
	}

	_, err = s.pool.Exec(ctx, `
		INSERT INTO checkpoints (workflow_id, run_id, event_id, temporal_event_id, git_commit, env_state, agent_steps, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (workflow_id, event_id) DO NOTHING
	`, cp.WorkflowID, cp.RunID, cp.EventID, cp.TemporalEventID, cp.GitCommit, envJSON, stepsJSON, cp.CreatedAt)

	if err != nil {
		return fmt.Errorf("Save: insert failed: %w", err)
	}
	return nil
}

// Get retrieves the best available Checkpoint for a target event.
// It finds the largest event_id <= the requested eventID. This allows
// rewinding to arbitrary timeline events even if a checkpoint wasn't
// taken at that exact ID.
func (s *Store) Get(workflowID string, eventID int64) (*types.Checkpoint, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var cp types.Checkpoint
	var envJSON, stepsJSON []byte

	// Find the largest checkpoint ID at or before the target
	err := s.pool.QueryRow(ctx, `
		SELECT workflow_id, run_id, event_id, temporal_event_id, git_commit, env_state, agent_steps, created_at
		FROM checkpoints
		WHERE workflow_id = $1 AND event_id <= $2
		ORDER BY event_id DESC
		LIMIT 1
	`, workflowID, eventID).Scan(
		&cp.WorkflowID, &cp.RunID, &cp.EventID, &cp.TemporalEventID,
		&cp.GitCommit, &envJSON, &stepsJSON, &cp.CreatedAt,
	)
	if err == pgx.ErrNoRows {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("Get: query failed: %w", err)
	}

	if err := json.Unmarshal(envJSON, &cp.EnvState); err != nil {
		return nil, fmt.Errorf("Get: unmarshal env_state: %w", err)
	}
	if err := json.Unmarshal(stepsJSON, &cp.AgentSteps); err != nil {
		return nil, fmt.Errorf("Get: unmarshal agent_steps: %w", err)
	}
	return &cp, nil
}

// Latest returns the most recent checkpoint for a workflow (highest event_id).
func (s *Store) Latest(workflowID string) (*types.Checkpoint, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var cp types.Checkpoint
	var envJSON, stepsJSON []byte

	err := s.pool.QueryRow(ctx, `
		SELECT workflow_id, run_id, event_id, temporal_event_id, git_commit, env_state, agent_steps, created_at
		FROM checkpoints
		WHERE workflow_id = $1
		ORDER BY event_id DESC
		LIMIT 1
	`, workflowID).Scan(
		&cp.WorkflowID, &cp.RunID, &cp.EventID, &cp.TemporalEventID,
		&cp.GitCommit, &envJSON, &stepsJSON, &cp.CreatedAt,
	)
	if err == pgx.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("Latest: query failed: %w", err)
	}

	_ = json.Unmarshal(envJSON, &cp.EnvState)
	_ = json.Unmarshal(stepsJSON, &cp.AgentSteps)
	return &cp, nil
}

// ─────────────────────────────────────────────────────────────────────────────
// Action cache operations (zero-cost replay)
// ─────────────────────────────────────────────────────────────────────────────

// CacheAction persists an ActionResult keyed by (workflowID, eventID).
// This is what enables deterministic replay without re-calling LLMs or tools.
func (s *Store) CacheAction(workflowID string, eventID int64, result types.ActionResult) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resultJSON, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("CacheAction: marshal result: %w", err)
	}

	_, err = s.pool.Exec(ctx, `
		INSERT INTO action_cache (workflow_id, event_id, action_type, input_hash, result, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (workflow_id, event_id) DO NOTHING
	`, workflowID, eventID, result.IntentID, "", resultJSON, result.Timestamp)

	if err != nil {
		return fmt.Errorf("CacheAction: insert failed: %w", err)
	}
	return nil
}

// GetCachedAction retrieves a cached ActionResult. Returns (nil, false) on miss.
// Activities call this first — a cache hit means we're in replay mode.
func (s *Store) GetCachedAction(workflowID string, eventID int64) (*types.ActionResult, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var resultJSON []byte
	err := s.pool.QueryRow(ctx, `
		SELECT result FROM action_cache
		WHERE workflow_id = $1 AND event_id = $2
	`, workflowID, eventID).Scan(&resultJSON)

	if err != nil {
		return nil, false
	}

	var result types.ActionResult
	if err := json.Unmarshal(resultJSON, &result); err != nil {
		return nil, false
	}
	return &result, true
}

// ─────────────────────────────────────────────────────────────────────────────
// Fork audit trail
// ─────────────────────────────────────────────────────────────────────────────

// RecordFork persists a TimelineFork record for full audit traceability.
func (s *Store) RecordFork(fork types.TimelineFork) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := s.pool.Exec(ctx, `
		INSERT INTO timeline_forks
			(id, original_workflow_id, original_run_id, new_workflow_id, new_run_id,
			 branched_from_event_id, correction, operator, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
	`, fork.ID, fork.OriginalWorkflowID, fork.OriginalRunID,
		fork.NewWorkflowID, fork.NewRunID,
		fork.BranchedFromEventID, fork.Correction,
		fork.Operator, fork.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("RecordFork: insert failed: %w", err)
	}
	return nil
}

// ListForks returns all forks for a given workflow, ordered by creation time.
func (s *Store) ListForks(workflowID string) ([]types.TimelineFork, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rows, err := s.pool.Query(ctx, `
		SELECT id, original_workflow_id, original_run_id, new_workflow_id, new_run_id,
		       branched_from_event_id, correction, operator, created_at
		FROM timeline_forks
		WHERE original_workflow_id = $1
		ORDER BY created_at ASC
	`, workflowID)
	if err != nil {
		return nil, fmt.Errorf("ListForks: query failed: %w", err)
	}
	defer rows.Close()

	var forks []types.TimelineFork
	for rows.Next() {
		var f types.TimelineFork
		if err := rows.Scan(
			&f.ID, &f.OriginalWorkflowID, &f.OriginalRunID,
			&f.NewWorkflowID, &f.NewRunID,
			&f.BranchedFromEventID, &f.Correction,
			&f.Operator, &f.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("ListForks: scan failed: %w", err)
		}
		forks = append(forks, f)
	}
	return forks, rows.Err()
}
