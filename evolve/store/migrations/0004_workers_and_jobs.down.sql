-- 0004_workers_and_jobs.down.sql
DROP INDEX IF EXISTS evo.jobs_requirements_idx;
DROP INDEX IF EXISTS evo.jobs_assigned_worker_idx;
DROP INDEX IF EXISTS evo.jobs_status_idx;
DROP TABLE IF EXISTS evo.jobs;

DROP INDEX IF EXISTS evo.workers_permissions_idx;
DROP INDEX IF EXISTS evo.workers_cpu_features_idx;
DROP INDEX IF EXISTS evo.workers_declared_queues_idx;
DROP INDEX IF EXISTS evo.workers_status_heartbeat_idx;
DROP TABLE IF EXISTS evo.workers;
