-- 0005_reindex_skipped.up.sql
-- Tracks per-arxiv-id reindex skip decisions so the corpus workflow's
-- WorkSet query can exclude papers we've recently determined have no
-- LaTeX source. Without this, ContinueAsNew loops re-process the same
-- thousands of skipped papers on every continuation.
CREATE TABLE evo.reindex_skipped (
    arxiv_id        TEXT        PRIMARY KEY,
    reason          TEXT        NOT NULL,           -- 'not_latex' | 'invalid_arxiv_id' | 'ingest_not_ok' | ...
    last_skipped_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    skip_count      INTEGER     NOT NULL DEFAULT 1
);
CREATE INDEX reindex_skipped_recent_idx
  ON evo.reindex_skipped (last_skipped_at DESC);
