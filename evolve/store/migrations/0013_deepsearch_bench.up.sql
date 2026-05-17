-- 0013_deepsearch_bench.up.sql
-- Per-arm rows for the deepsearch bench harness (see
-- deepresearch/nano-research/cmd/deepsearch-bench/). Tracks trend over time
-- across arms (ldr-raw | nano-no-ds | nano-with-ds | searchcore) so we
-- can verify Phase B's searchcore reaches parity with the Phase A LDR baseline.

CREATE TABLE evo.deepsearch_bench_runs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    harness_version TEXT NOT NULL,
    dataset         TEXT NOT NULL,
    arm             TEXT NOT NULL,
    question_id     TEXT NOT NULL,
    question        TEXT NOT NULL,
    answer_text     TEXT NOT NULL,
    n_sources       INT  NOT NULL DEFAULT 0,
    elapsed_ms      INT  NOT NULL,
    judged_score    REAL,
    judged_at       TIMESTAMPTZ,
    metadata        JSONB NOT NULL DEFAULT '{}',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX deepsearch_bench_arm_dataset_idx  ON evo.deepsearch_bench_runs (arm, dataset, created_at);
CREATE INDEX deepsearch_bench_question_arm_idx ON evo.deepsearch_bench_runs (question_id, arm);
