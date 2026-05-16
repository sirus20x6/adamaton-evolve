-- 0006_skills_rae.up.sql
-- Adds the SkillRAE multi-level skill graph (Meng/Wang/Fang, arXiv 2605.10114).
-- The core idea: a flat semantic search over whole-skill chunks underuses the
-- skill library — agents pick the right skill but miss the specific subunit
-- that matters, or miss a relevant subunit hiding inside a non-selected skill.
-- SkillRAE adds three layers on top of the existing evo.skills table:
--
--   skill_subunits        — small reusable fragments extracted from each
--                           skill body (procedural steps, element refs,
--                           constraint statements). Globally deduplicated
--                           via content_hash so the same procedure shared
--                           across skills lives once.
--   skill_subunit_edges   — many-to-many E ⊆ S × U. Carries the "which
--                           skill emitted this subunit" relationship plus
--                           line_no for jump-to-source.
--   skill_communities     — clusters built offline by KMeans over a
--                           composite skill text (top-IDF subunits +
--                           description). Used by the top-down retrieval
--                           boost (1 + λ·𝟙[s ∈ B(q)]).
--   skill_rae_traces      — one row per /v1/rae/compile or fallback call,
--                           for A/B telemetry against the existing flat
--                           FormatSkillsBlock path.
--
-- New columns on evo.skills slot in cached per-skill embeddings + the
-- community_id assignment.

CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE evo.skill_subunits (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    content       TEXT NOT NULL,
    content_hash  TEXT NOT NULL UNIQUE,
    kind          TEXT NOT NULL,
    length        INT  NOT NULL,
    idf           REAL NOT NULL DEFAULT 0,
    embedding     vector(1024),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX skill_subunits_kind_idx ON evo.skill_subunits (kind);
CREATE INDEX skill_subunits_emb_hnsw
    ON evo.skill_subunits USING hnsw (embedding vector_cosine_ops);

CREATE TABLE evo.skill_subunit_edges (
    skill_id   UUID NOT NULL REFERENCES evo.skills(id)         ON DELETE CASCADE,
    subunit_id UUID NOT NULL REFERENCES evo.skill_subunits(id) ON DELETE CASCADE,
    line_no    INT,
    PRIMARY KEY (skill_id, subunit_id)
);
-- Composite (subunit_id, skill_id) so the bottom-up projection JOIN runs
-- as an index-only scan. At ~50k subunits the projection query is
-- ``WHERE subunit_id = ANY($1)`` GROUP BY skill_id; we want the leaf
-- nodes to carry skill_id without a heap visit.
CREATE INDEX skill_subunit_edges_subunit_idx
    ON evo.skill_subunit_edges (subunit_id, skill_id);

CREATE TABLE evo.skill_communities (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    label               TEXT NOT NULL,
    representative_text TEXT NOT NULL,
    embedding           vector(1024) NOT NULL,
    member_count        INT  NOT NULL DEFAULT 0,
    computed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX skill_communities_emb_hnsw
    ON evo.skill_communities USING hnsw (embedding vector_cosine_ops);

ALTER TABLE evo.skills
    ADD COLUMN community_id          UUID REFERENCES evo.skill_communities(id),
    ADD COLUMN skill_text            TEXT,
    ADD COLUMN skill_embedding       vector(1024),
    ADD COLUMN description_embedding vector(1024),
    ADD COLUMN rae_indexed_at        TIMESTAMPTZ;
CREATE INDEX skills_community_id_idx ON evo.skills (community_id);
CREATE INDEX skills_skill_emb_hnsw
    ON evo.skills USING hnsw (skill_embedding vector_cosine_ops);

CREATE TABLE evo.skill_rae_traces (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id         TEXT NOT NULL,
    query           TEXT NOT NULL,
    variant         TEXT NOT NULL,
    selected_skills UUID[] NOT NULL DEFAULT '{}',
    rescued_count   INT NOT NULL DEFAULT 0,
    elapsed_ms      INT NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX skill_rae_traces_task_idx ON evo.skill_rae_traces (task_id);
CREATE INDEX skill_rae_traces_variant_idx ON evo.skill_rae_traces (variant);
