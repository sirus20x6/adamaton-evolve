CREATE SCHEMA IF NOT EXISTS evo;
CREATE EXTENSION IF NOT EXISTS vector;

-- evo.tasks: one row per benchmark problem the evolutionary loop can
-- run against. Domain is opaque (kernel | llvm | future ...) so the
-- evaluator contract stays parameterised.
CREATE TABLE evo.tasks (
    id            TEXT        PRIMARY KEY,
    domain        TEXT        NOT NULL,
    name          TEXT        NOT NULL,
    level         INTEGER     NOT NULL DEFAULT 1,
    seed_program  TEXT        NOT NULL,
    fitness_spec  JSONB       NOT NULL DEFAULT '{}',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX tasks_domain_idx ON evo.tasks (domain);

-- evo.runs: one row per EvolutionWorkflow execution. Tracks Temporal
-- workflow id + run id so we can stitch program lineage back to the
-- workflow that produced it.
CREATE TABLE evo.runs (
    id            TEXT        PRIMARY KEY,
    task_id       TEXT        NOT NULL REFERENCES evo.tasks(id),
    config        JSONB       NOT NULL DEFAULT '{}',
    status        TEXT        NOT NULL DEFAULT 'pending',
    temporal_id   TEXT        NOT NULL DEFAULT '',
    temporal_run  TEXT        NOT NULL DEFAULT '',
    started_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at   TIMESTAMPTZ
);

CREATE INDEX runs_task_idx       ON evo.runs (task_id);
CREATE INDEX runs_status_idx     ON evo.runs (status);

-- evo.programs: every candidate code blob the evolutionary loop has
-- ever produced. parent_id captures lineage; cell records the
-- MAP-Elites bucket the program landed in. speedup is the primary
-- fitness signal (NULL when the candidate failed correctness, so SELECT
-- ORDER BY speedup DESC NULLS LAST does the right thing).
CREATE TABLE evo.programs (
    id            BIGSERIAL   PRIMARY KEY,
    run_id        TEXT        NOT NULL REFERENCES evo.runs(id) ON DELETE CASCADE,
    parent_id     BIGINT      REFERENCES evo.programs(id),
    island        INTEGER     NOT NULL DEFAULT 0,
    generation    INTEGER     NOT NULL DEFAULT 0,
    cell          INTEGER[]   NOT NULL DEFAULT '{}',
    source        TEXT        NOT NULL,
    backend       TEXT        NOT NULL DEFAULT '',
    compiled      BOOLEAN     NOT NULL DEFAULT FALSE,
    correct       BOOLEAN     NOT NULL DEFAULT FALSE,
    speedup       DOUBLE PRECISION,
    metrics       JSONB       NOT NULL DEFAULT '{}',
    artifacts     JSONB       NOT NULL DEFAULT '{}',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX programs_run_idx        ON evo.programs (run_id, island, generation);
CREATE INDEX programs_run_cell_idx   ON evo.programs (run_id, cell);
CREATE INDEX programs_run_score_idx  ON evo.programs (run_id, speedup DESC NULLS LAST);

-- evo.insights: the cross-run lab notebook. When a child beats its
-- parent by THRESHOLD, the loop asks an LLM to summarise the
-- transformation and lands a row here. Subsequent MemoryQueryActivity
-- calls retrieve via pgvector HNSW. Embedding dim 1024 matches the
-- Octen-Embedding-0.6B sidecar already wired in core/contextmode's
-- AfterConnect hook (see octen_client.go OctenEmbedDim).
CREATE TABLE evo.insights (
    id                BIGSERIAL   PRIMARY KEY,
    domain            TEXT        NOT NULL,
    title             TEXT        NOT NULL,
    body              TEXT        NOT NULL,
    tags              TEXT[]      NOT NULL DEFAULT '{}',
    embedding         vector(1024),
    source_program_id BIGINT      REFERENCES evo.programs(id) ON DELETE SET NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX insights_domain_idx ON evo.insights (domain);
CREATE INDEX insights_hnsw_idx   ON evo.insights USING hnsw (embedding vector_cosine_ops)
    WHERE embedding IS NOT NULL;
