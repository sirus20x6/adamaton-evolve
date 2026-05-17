CREATE SCHEMA IF NOT EXISTS evo_datasets;

-- evo_datasets.datasets: one row per logical dataset (e.g. "ultrachat-dpo").
-- task_type is a controlled vocabulary so trainers can filter without
-- string matching on tags.
CREATE TABLE evo_datasets.datasets (
    id           TEXT        PRIMARY KEY,
    display_name TEXT        NOT NULL,
    description  TEXT        NOT NULL DEFAULT '',
    task_type    TEXT        NOT NULL
                 CHECK (task_type IN ('dpo','sft','eval','kernel-bench','pretrain','other')),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    archived_at  TIMESTAMPTZ
);

-- evo_datasets.dataset_versions: an immutable snapshot. Mutations
-- always produce a new version (monotonic int per dataset_id). status
-- moves pending -> importing -> [transforming -> ] ready (or failed).
CREATE TABLE evo_datasets.dataset_versions (
    id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_id   TEXT        NOT NULL REFERENCES evo_datasets.datasets(id) ON DELETE CASCADE,
    version      INT         NOT NULL,
    status       TEXT        NOT NULL DEFAULT 'pending'
                 CHECK (status IN ('pending','importing','transforming','ready','failed','deleted')),
    row_count    BIGINT,
    byte_count   BIGINT,
    format       TEXT        NOT NULL DEFAULT 'jsonl'
                 CHECK (format IN ('jsonl','parquet','csv','mixed')),
    notes        TEXT        NOT NULL DEFAULT '',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finalized_at TIMESTAMPTZ,
    UNIQUE (dataset_id, version)
);

CREATE INDEX dataset_versions_dataset_idx
    ON evo_datasets.dataset_versions (dataset_id, version DESC);

-- Partial index for worker scanners chasing un-finalised versions.
CREATE INDEX dataset_versions_status_idx
    ON evo_datasets.dataset_versions (status, created_at DESC)
    WHERE status IN ('pending','importing','transforming');

-- evo_datasets.dataset_sources: provenance per version. One version may
-- have multiple sources (e.g. a derived dataset assembled from two HF
-- repos), so this is a many-to-one.
CREATE TABLE evo_datasets.dataset_sources (
    id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    version_id   UUID        NOT NULL REFERENCES evo_datasets.dataset_versions(id) ON DELETE CASCADE,
    kind         TEXT        NOT NULL CHECK (kind IN ('local','huggingface','kaggle','derived')),
    ref          TEXT        NOT NULL,
    commit_hash  TEXT        NOT NULL DEFAULT '',
    license      TEXT        NOT NULL DEFAULT '',
    raw_metadata JSONB       NOT NULL DEFAULT '{}',
    fetched_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX dataset_sources_version_idx
    ON evo_datasets.dataset_sources (version_id);

-- evo_datasets.dataset_files: object inventory for a version. object_key
-- is the S3 path; sha256 is the content hash for dedup + integrity.
CREATE TABLE evo_datasets.dataset_files (
    id         UUID   PRIMARY KEY DEFAULT gen_random_uuid(),
    version_id UUID   NOT NULL REFERENCES evo_datasets.dataset_versions(id) ON DELETE CASCADE,
    object_key TEXT   NOT NULL,
    file_path  TEXT   NOT NULL,
    byte_size  BIGINT NOT NULL,
    sha256     TEXT   NOT NULL,
    row_count  BIGINT,
    format     TEXT   NOT NULL,
    UNIQUE (version_id, file_path)
);

CREATE INDEX dataset_files_version_idx
    ON evo_datasets.dataset_files (version_id);

-- evo_datasets.dataset_tags: free-form many-to-many tags on a dataset
-- (separate from the controlled task_type).
CREATE TABLE evo_datasets.dataset_tags (
    dataset_id TEXT NOT NULL REFERENCES evo_datasets.datasets(id) ON DELETE CASCADE,
    tag        TEXT NOT NULL,
    PRIMARY KEY (dataset_id, tag)
);

CREATE INDEX dataset_tags_tag_idx
    ON evo_datasets.dataset_tags (tag);

-- evo_datasets.dataset_splits: a named split-set over a version.
-- ratios/split_names arrays are aligned. kfold > 0 marks a fold from
-- a k-fold series (named "fold-0", "fold-1", ...).
CREATE TABLE evo_datasets.dataset_splits (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    version_id  UUID        NOT NULL REFERENCES evo_datasets.dataset_versions(id) ON DELETE CASCADE,
    name        TEXT        NOT NULL,
    salt        TEXT        NOT NULL,
    ratios      REAL[]      NOT NULL,
    split_names TEXT[]      NOT NULL,
    kfold       INT         NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (version_id, name)
);

-- evo_datasets.split_assignments: per-row bucket assignment for a split
-- set. row_ref is "<file_id>:<row_index>" — stable across reads of the
-- same file because order is deterministic for both JSONL and Parquet.
CREATE TABLE evo_datasets.split_assignments (
    split_id   UUID NOT NULL REFERENCES evo_datasets.dataset_splits(id) ON DELETE CASCADE,
    row_ref    TEXT NOT NULL,
    split_name TEXT NOT NULL,
    PRIMARY KEY (split_id, row_ref)
);

CREATE INDEX split_assignments_split_name_idx
    ON evo_datasets.split_assignments (split_id, split_name);

-- evo_datasets.quality_observations: feedback from a training run that
-- consumed this version. distill_run_id references evo.distill_runs.id
-- but is NOT FK-enforced — keeping evo_datasets free of cross-schema
-- coupling so it can be migrated, dropped, or moved independently.
CREATE TABLE evo_datasets.quality_observations (
    id             UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    version_id     UUID        NOT NULL REFERENCES evo_datasets.dataset_versions(id) ON DELETE CASCADE,
    distill_run_id UUID        NOT NULL,
    eval_delta     REAL,
    won            BOOLEAN,
    raw_metrics    JSONB       NOT NULL DEFAULT '{}',
    observed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX quality_observations_version_idx
    ON evo_datasets.quality_observations (version_id, observed_at DESC);

CREATE INDEX quality_observations_run_idx
    ON evo_datasets.quality_observations (distill_run_id);
