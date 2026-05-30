-- 0020_jobs_retention.up.sql
-- Supports the scheduled jobs-retention purge (PurgeJobsWorkflow /
-- MaintenanceActivities.PurgeOldJobs). The purge deletes terminal-status
-- rows whose updated_at is older than the retention window, picking the
-- oldest rows first:
--
--   SELECT id FROM evo.jobs
--   WHERE status = ANY(...) AND updated_at < NOW() - interval
--   ORDER BY updated_at LIMIT N;
--
-- The existing jobs_status_idx is (status, created_at DESC), which doesn't
-- cover the updated_at age filter + ordering. This btree on
-- (status, updated_at) makes the victim-selection CTE index-only-ish and
-- bounds the per-batch scan to the rows actually being purged.

CREATE INDEX IF NOT EXISTS jobs_status_updated_idx
    ON evo.jobs (status, updated_at);
