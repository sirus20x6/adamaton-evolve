-- 0021_distill_candidates_analyze.up.sql
-- Keeps the trainer dataprep scan off a full-table path.
--
-- Migration 0009 created a partial index on distill_candidates:
--   CREATE INDEX distill_candidates_unused_idx
--       ON evo.distill_candidates (label)
--       WHERE label = 'valid_correction' AND used_in_run IS NULL;
-- It covers the hot dataprep SELECT ("valid_correction rows not yet consumed").
-- The risk it leaves open is planner-stats staleness: as runs stamp
-- used_in_run on candidates the fraction of rows matching the partial
-- predicate shrinks fast, and if autovacuum's ANALYZE hasn't caught up the
-- planner can mis-estimate the partial index's selectivity and revert to a
-- seq scan on distill_candidates.
--
-- Two-part fix:
--  1) (this migration, one-time) refresh stats now so the index is used
--     immediately after deploy — ANALYZE is transaction-safe, so it is fine
--     inside golang-migrate's per-file transaction. (CONCURRENTLY index
--     rebuilds are NOT transaction-safe and deliberately not used here.)
--  2) (ongoing) the scheduled MaintenanceActivities.AnalyzeDistillCandidates
--     activity re-ANALYZEs the table periodically so stats never drift far
--     between autovacuum passes. See evolve/activities/maintenance.go.
--
-- The index DDL is repeated with IF NOT EXISTS purely as a forward-only
-- safety net (0009 created it unconditionally; if an out-of-band drop ever
-- removed it, this restores it without erroring on the common case where it
-- already exists). It is otherwise a no-op.

CREATE INDEX IF NOT EXISTS distill_candidates_unused_idx
    ON evo.distill_candidates (label)
    WHERE label = 'valid_correction' AND used_in_run IS NULL;

ANALYZE evo.distill_candidates;
