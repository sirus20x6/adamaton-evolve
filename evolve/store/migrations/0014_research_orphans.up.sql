-- 0014_research_orphans.up.sql
-- Per-iter orphan rows for the searchcore IterativeRefinement strategy.
-- Orphans are AdapterHits the LLM saw but did not cite in SYNTHESIS or
-- NEXT_QUERY during a given iteration. The strategy carries them forward
-- to the next iter's prompt; if the LLM cites one there, that row's
-- resurrected_in_iter is stamped. This is TGS-RAG Channel 2 (Text-to-Graph
-- Memory-based Orphan Entity Bridging from arxiv 2605.05643), implemented
-- at hit granularity rather than entity granularity since searchcore
-- adapters return free-text hits.
--
-- The schema is intentionally read-mostly for analytics ("did orphan
-- bridging help?"): the inner loop's load-bearing state lives in-memory
-- inside Strategy.Run(). This table is the audit trail.

CREATE TABLE evo.research_orphans (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id               UUID NOT NULL REFERENCES evo.research_runs(id) ON DELETE CASCADE,
    question_id          UUID NOT NULL,
    strategy_id          TEXT NOT NULL,
    captured_in_iter     INT  NOT NULL,
    hit_url              TEXT NOT NULL,
    hit_title            TEXT NOT NULL,
    hit_snippet          TEXT NOT NULL,
    hit_trust            REAL,
    resurrected_in_iter  INT,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX research_orphans_run_question_idx ON evo.research_orphans (run_id, question_id, captured_in_iter);
CREATE INDEX research_orphans_strategy_idx     ON evo.research_orphans (strategy_id);
