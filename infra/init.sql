-- Lemnis checkpoint & state database
-- Run automatically by docker-compose on first start

-- Checkpoints: one row per (workflow_id, event_id)
-- Stores git commit hash + serialized env at that point in time
CREATE TABLE IF NOT EXISTS checkpoints (
    workflow_id         TEXT        NOT NULL,
    run_id              TEXT        NOT NULL,
    event_id            BIGINT      NOT NULL,
    -- temporal_event_id: the real Temporal WorkflowTaskCompleted event ID.
    -- This is what ResetWorkflowExecution actually requires.
    -- Our app-level event_id and Temporal's internal IDs are different spaces.
    temporal_event_id   BIGINT      NOT NULL DEFAULT 0,
    git_commit          TEXT        NOT NULL,
    env_state           JSONB       NOT NULL DEFAULT '{}',
    agent_steps         JSONB       NOT NULL DEFAULT '[]',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (workflow_id, event_id)
);

-- Migration: add temporal_event_id to existing tables (idempotent)
ALTER TABLE checkpoints ADD COLUMN IF NOT EXISTS temporal_event_id BIGINT NOT NULL DEFAULT 0;


CREATE INDEX IF NOT EXISTS idx_checkpoints_workflow ON checkpoints (workflow_id, event_id DESC);

-- Action cache: deterministic replay — avoid re-calling LLMs or tools
-- Keyed by (workflow_id, event_id): same event always returns same result
CREATE TABLE IF NOT EXISTS action_cache (
    workflow_id     TEXT        NOT NULL,
    event_id        BIGINT      NOT NULL,
    action_type     TEXT        NOT NULL,
    input_hash      TEXT        NOT NULL,  -- sha256(intent payload)
    result          JSONB       NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (workflow_id, event_id)
);

-- Timeline forks: audit trail of every rewind + correction
CREATE TABLE IF NOT EXISTS timeline_forks (
    id                      UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    original_workflow_id    TEXT        NOT NULL,
    original_run_id         TEXT        NOT NULL,
    new_workflow_id         TEXT        NOT NULL,
    new_run_id              TEXT,
    branched_from_event_id  BIGINT      NOT NULL,
    correction              TEXT        NOT NULL,
    operator                TEXT,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_forks_original ON timeline_forks (original_workflow_id, branched_from_event_id);
