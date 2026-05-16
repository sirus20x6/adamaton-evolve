-- 0007_nano_research.up.sql
-- Adds the foundation for the nano-research service (autonomous research
-- pipeline patterned after OpenRaiser/NanoResearch + arXiv 2605.10813) and
-- global LLM call attribution.
--
-- The new model registry separates "closed" (Claude Opus via Claude Code,
-- not trainable) from "open" (local Qwen via vLLM, trainable). Every LLM
-- call writes a row to evo.llm_traces stamped with model_id so the later
-- self-distillation pipeline (arXiv 2603.12273) cannot accidentally mix
-- training data across model families. The trainable=BOOLEAN flag is the
-- single source of truth — the harvester refuses any candidate whose
-- producing model has trainable=false.
--
-- The seven new tables, in dependency order:
--
--   models               — keyed by stable string id ("qwen3.6-27b-ft-2026-05-14")
--                          so callers don't track UUIDs. parent_model_id chains
--                          finetune lineage; retired_at marks superseded heads.
--   llm_sessions         — one row per logical activity that may emit many LLM
--                          calls. kind ∈ {"nano-research","delegator",
--                          "r2g-extract","evolve-mutate", ...}; external_id links
--                          back to the originating run/task id.
--   llm_traces           — one row per LLM call. prompt + response stored
--                          verbatim. previous_trace_id chains turns within a
--                          session for the follow-up / distillation harvester.
--   research_runs        — nano-research run lifecycle. workspace path,
--                          temporal workflow id, status enum.
--   research_artifacts   — per-stage produced files (markdown/code/figure/pdf/
--                          json). path is workspace-relative; trace_id links
--                          back to the LLM call that produced it (nullable for
--                          deterministic artifacts like figures).
--   distill_candidates   — pairs of (trace, next-trace-in-session) populated
--                          nightly by HarvestCandidatesActivity. label is null
--                          until a human (or auto heuristic) flags valid_
--                          correction / unrelated / continuation.

CREATE TABLE evo.models (
    id              TEXT PRIMARY KEY,
    family          TEXT NOT NULL,
    kind            TEXT NOT NULL CHECK (kind IN ('closed','open')),
    trainable       BOOLEAN NOT NULL,
    base_endpoint   TEXT,
    parent_model_id TEXT REFERENCES evo.models(id),
    metadata        JSONB NOT NULL DEFAULT '{}',
    started_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    retired_at      TIMESTAMPTZ
);
CREATE INDEX models_family_active_idx
    ON evo.models (family) WHERE retired_at IS NULL;

CREATE TABLE evo.llm_sessions (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    kind        TEXT NOT NULL,
    external_id TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX llm_sessions_kind_external_idx
    ON evo.llm_sessions (kind, external_id);

CREATE TABLE evo.llm_traces (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    session_id        UUID NOT NULL REFERENCES evo.llm_sessions(id) ON DELETE CASCADE,
    previous_trace_id UUID REFERENCES evo.llm_traces(id),
    model_id          TEXT NOT NULL REFERENCES evo.models(id),
    stage             TEXT,
    skill_context     TEXT,
    memory_context    TEXT,
    prompt            TEXT NOT NULL,
    response          TEXT NOT NULL,
    input_tokens      INT,
    output_tokens     INT,
    latency_ms        INT,
    metadata          JSONB NOT NULL DEFAULT '{}',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX llm_traces_session_created_idx
    ON evo.llm_traces (session_id, created_at);
CREATE INDEX llm_traces_model_idx
    ON evo.llm_traces (model_id);
-- Partial: only chained pairs are distillation candidates. Tiny index on a
-- 99%-NULL column; covers the harvester's hot scan.
CREATE INDEX llm_traces_followup_idx
    ON evo.llm_traces (previous_trace_id) WHERE previous_trace_id IS NOT NULL;

CREATE TABLE evo.research_runs (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    topic        TEXT NOT NULL,
    profile      TEXT NOT NULL DEFAULT 'local_quick',
    status       TEXT NOT NULL DEFAULT 'pending'
                  CHECK (status IN ('pending','running','completed','failed','cancelled')),
    session_id   UUID NOT NULL REFERENCES evo.llm_sessions(id),
    workspace    TEXT NOT NULL,
    workflow_id  TEXT,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);
CREATE INDEX research_runs_status_started_idx
    ON evo.research_runs (status, started_at DESC);

CREATE TABLE evo.research_artifacts (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id      UUID NOT NULL REFERENCES evo.research_runs(id) ON DELETE CASCADE,
    stage       TEXT NOT NULL,
    kind        TEXT NOT NULL
                 CHECK (kind IN ('markdown','code','figure','pdf','json','tex','log')),
    name        TEXT NOT NULL,
    path        TEXT NOT NULL,
    bytes       BIGINT,
    trace_id    UUID,  -- intentionally NOT a FK: the trace row is written
                       -- async by the TraceSink and may not exist yet when
                       -- the artifact insert lands. trace_id is informational
                       -- only; queries that need a verified link should JOIN
                       -- on evo.llm_traces.id directly.
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (run_id, stage, name)
);
CREATE INDEX research_artifacts_run_stage_idx
    ON evo.research_artifacts (run_id, stage);

CREATE TABLE evo.distill_candidates (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    trace_id          UUID NOT NULL REFERENCES evo.llm_traces(id) ON DELETE CASCADE,
    followup_trace_id UUID NOT NULL REFERENCES evo.llm_traces(id) ON DELETE CASCADE,
    delta_seconds     INT NOT NULL,
    label             TEXT
                       CHECK (label IS NULL OR label IN ('valid_correction','unrelated','continuation')),
    labelled_by       TEXT,
    labelled_at       TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (trace_id, followup_trace_id)
);
CREATE INDEX distill_candidates_label_idx ON evo.distill_candidates (label);

-- Bootstrap rows for the models we actually use today. Future finetunes
-- get inserted by the trainer workflow when it produces them.
--
-- Claude family: kind='closed', trainable=false — distillation harvester
-- skips them entirely. Useful as teacher targets only.
-- Qwen family: kind='open', trainable=true — the primary training target.
-- CLI-agent wrappers (opencode/codex/gemini-cli) record one trace per
-- invocation as a black-box; model row exists so the FK is satisfiable.
INSERT INTO evo.models (id, family, kind, trainable, base_endpoint, metadata) VALUES
    ('claude-opus-4-7',              'claude-opus',   'closed', false, NULL,
     '{"ctx_window": 200000, "via": "claude-code"}'),
    ('claude-haiku-4-5-20251001',    'claude-haiku',  'closed', false, NULL,
     '{"ctx_window": 200000, "via": "claude-code"}'),
    ('qwen3.6-27b-base',             'qwen3.6-27b',   'open',   true,  'http://10.0.4.37:9080/v1',
     '{"ctx_window": 32768, "quantization": "nvfp8"}'),
    ('opencode-default',             'opencode-cli',  'closed', false, NULL,
     '{"note": "subprocess agent; underlying model varies"}'),
    ('codex-default',                'codex-cli',     'closed', false, NULL,
     '{"note": "subprocess agent; underlying model varies"}'),
    ('gemini-default',               'gemini-cli',    'closed', false, NULL,
     '{"note": "subprocess agent; underlying model varies"}')
ON CONFLICT (id) DO NOTHING;
