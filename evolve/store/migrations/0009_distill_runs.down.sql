-- 0009_distill_runs.down.sql — reverse of 0009_distill_runs.up.sql.

DROP INDEX IF EXISTS evo.distill_candidates_unused_idx;
ALTER TABLE evo.distill_candidates DROP COLUMN IF EXISTS used_in_run;

DROP INDEX IF EXISTS evo.distill_runs_status_started_idx;
DROP TABLE IF EXISTS evo.distill_runs;
