-- evo.skills: the canonical record for every skill our agents can use.
-- R2R holds the chunks + embeddings + graph; this table holds the
-- editable source of truth. depends_on is an array of evo.skills.id
-- enforced at the application layer (UUID[] has no FK in Postgres).
CREATE TABLE evo.skills (
    id                UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    name              TEXT         NOT NULL UNIQUE,
    description       TEXT         NOT NULL,
    body              TEXT         NOT NULL,
    when_to_use       TEXT,
    example           TEXT,
    community         TEXT,
    tags              TEXT[]       NOT NULL DEFAULT '{}',
    depends_on        UUID[]       NOT NULL DEFAULT '{}',

    -- Provenance + dedup. source_sha is a sha256 hex of the raw body
    -- (manual entries) or of the upstream file (claude-files / github).
    -- The partial-unique index below lets dedup fail loudly on
    -- re-ingestion of identical content.
    origin            TEXT         NOT NULL,
    source_url        TEXT,
    source_sha        TEXT,
    source_checked_at TIMESTAMPTZ,

    -- Mirrored R2R state. r2r_document_id is populated by Phase 2 (the
    -- mirror-on-save step); Phase 1 leaves it null.
    r2r_document_id   UUID,
    r2r_corpus_id     UUID,

    created_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX skills_source_sha_uniq
    ON evo.skills(source_sha) WHERE source_sha IS NOT NULL;
CREATE INDEX skills_community_idx ON evo.skills (community);
CREATE INDEX skills_tags_idx      ON evo.skills USING GIN (tags);
CREATE INDEX skills_origin_idx    ON evo.skills (origin);

-- evo.skill_usages records every time the delegator surfaced a skill
-- to a running agent. Populated by Phase 5; created here so the
-- migration story stays single-step.
CREATE TABLE evo.skill_usages (
    skill_id    UUID         NOT NULL REFERENCES evo.skills(id) ON DELETE CASCADE,
    task_id     TEXT         NOT NULL,
    used_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    was_helpful BOOLEAN,
    PRIMARY KEY (skill_id, task_id)
);

CREATE INDEX skill_usages_task_idx ON evo.skill_usages (task_id);
