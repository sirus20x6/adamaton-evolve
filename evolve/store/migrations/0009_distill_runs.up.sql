-- 0009_distill_runs.up.sql
-- Adds the per-training-run lifecycle table for the Phase Q self-distillation
-- trainer (DPO via Unsloth on Blackwell), and stamps distill_candidates with
-- a backreference so the dataprep step can skip already-consumed rows.
--
-- The trainer workflow inserts one row at start (status='pending'), then
-- updates the same row through 'dataprep' → 'training' → 'eval' →
-- 'promoted' (or 'rejected' if the eval delta is too small, or 'failed'
-- on any activity error). new_model_id is null until the promote step
-- inserts the new evo.models row and points the registry at it.
--
-- distill_candidates.used_in_run gates the dataprep SELECT so the next
-- run picks up only fresh candidates — the partial index on
-- (label) WHERE used_in_run IS NULL keeps that scan cheap as the table
-- grows.

CREATE TABLE evo.distill_runs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    parent_model_id TEXT NOT NULL REFERENCES evo.models(id),
    new_model_id    TEXT REFERENCES evo.models(id),
    status          TEXT NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending','dataprep','training','eval','promoted','rejected','failed')),
    sample_count    INT,
    eval_old_mean   REAL,
    eval_new_mean   REAL,
    eval_delta      REAL,
    adapter_path    TEXT,
    error           TEXT,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at    TIMESTAMPTZ
);
CREATE INDEX distill_runs_status_started_idx
    ON evo.distill_runs (status, started_at DESC);

ALTER TABLE evo.distill_candidates
    ADD COLUMN IF NOT EXISTS used_in_run UUID REFERENCES evo.distill_runs(id);

-- Partial index covers the hot dataprep scan: "valid_correction rows not
-- yet consumed". The same scan happens every time the trainer fires; we
-- want it to stay O(unused rows) regardless of how many promoted runs
-- have accumulated.
CREATE INDEX distill_candidates_unused_idx
    ON evo.distill_candidates (label)
    WHERE label = 'valid_correction' AND used_in_run IS NULL;
