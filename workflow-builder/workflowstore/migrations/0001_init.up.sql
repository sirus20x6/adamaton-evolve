CREATE SCHEMA IF NOT EXISTS workflow;

-- Workflow definitions saved by the visual builder. id is a UUID minted
-- by the caller; we keep it TEXT rather than UUID so the column type
-- matches what the Go side already generates via google/uuid.
CREATE TABLE workflow.definitions (
    id          TEXT        PRIMARY KEY,
    name        TEXT        NOT NULL,
    description TEXT        NOT NULL DEFAULT '',
    definition  TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL
);

-- Execution records for definitions. ON DELETE CASCADE is wired in from
-- the start — the sqlite store had a one-shot retrofit migration for
-- pre-cascade tables; postgres declares it correctly here and the
-- retrofit code is gone.
CREATE TABLE workflow.runs (
    id            TEXT        PRIMARY KEY,
    definition_id TEXT        NOT NULL REFERENCES workflow.definitions(id) ON DELETE CASCADE,
    temporal_id   TEXT        NOT NULL,
    temporal_run  TEXT        NOT NULL,
    status        TEXT        NOT NULL DEFAULT 'running',
    input         TEXT        NOT NULL DEFAULT '{}',
    output        TEXT,
    started_at    TIMESTAMPTZ NOT NULL,
    finished_at   TIMESTAMPTZ
);

CREATE INDEX idx_runs_definition ON workflow.runs (definition_id);
CREATE INDEX idx_runs_status     ON workflow.runs (status);
