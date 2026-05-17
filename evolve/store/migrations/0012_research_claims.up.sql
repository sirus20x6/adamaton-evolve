-- 0012_research_claims.up.sql
-- Adds the claim/evidence graph backing the searchcore retrieval package
-- (deepresearch/searchcore/). Strategies write claims + evidence + edges
-- into these tables as they run; the synthesizer reads scoped subgraphs.
--
-- Phase B minimal columns only. Phase C will ALTER to add:
--   research_claims: confidence REAL, status TEXT, adversarial_survived INT,
--                    embedding VECTOR(1024), stance TEXT
--   research_evidence: embedding VECTOR(1024), pdf_artifact_id UUID, excerpt_bbox JSONB
--   claim_edges: strategy_id TEXT (credit assignment)
-- Plus new tables: evo.strategy_perf, evo.source_trust. All explicit Phase C scope.

CREATE TABLE evo.research_claims (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id      UUID NOT NULL REFERENCES evo.research_runs(id) ON DELETE CASCADE,
    question_id UUID NOT NULL,
    strategy_id TEXT NOT NULL,
    mode        TEXT NOT NULL CHECK (mode IN ('fresh','leaf','counter_search')),
    text        TEXT NOT NULL,
    n_sources   INT  NOT NULL DEFAULT 0,
    trace_id    UUID,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX research_claims_run_question_idx ON evo.research_claims (run_id, question_id);
CREATE INDEX research_claims_strategy_idx     ON evo.research_claims (strategy_id);

CREATE TABLE evo.research_evidence (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    claim_id     UUID NOT NULL REFERENCES evo.research_claims(id) ON DELETE CASCADE,
    source_id    TEXT NOT NULL,
    source_trust REAL NOT NULL DEFAULT 0.5,
    url          TEXT,
    snippet      TEXT NOT NULL,
    fetched_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX research_evidence_claim_idx ON evo.research_evidence (claim_id);

CREATE TABLE evo.claim_edges (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    src_claim_id UUID NOT NULL REFERENCES evo.research_claims(id) ON DELETE CASCADE,
    dst_claim_id UUID NOT NULL REFERENCES evo.research_claims(id) ON DELETE CASCADE,
    kind         TEXT NOT NULL CHECK (kind IN ('supports','contradicts','elaborates','derives_from')),
    weight       REAL NOT NULL DEFAULT 1.0,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (src_claim_id, dst_claim_id, kind)
);
CREATE INDEX claim_edges_src_idx ON evo.claim_edges (src_claim_id);
CREATE INDEX claim_edges_dst_idx ON evo.claim_edges (dst_claim_id);
