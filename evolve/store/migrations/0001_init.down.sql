DROP INDEX IF EXISTS evo.insights_hnsw_idx;
DROP INDEX IF EXISTS evo.insights_domain_idx;
DROP TABLE IF EXISTS evo.insights;

DROP INDEX IF EXISTS evo.programs_run_score_idx;
DROP INDEX IF EXISTS evo.programs_run_cell_idx;
DROP INDEX IF EXISTS evo.programs_run_idx;
DROP TABLE IF EXISTS evo.programs;

DROP INDEX IF EXISTS evo.runs_status_idx;
DROP INDEX IF EXISTS evo.runs_task_idx;
DROP TABLE IF EXISTS evo.runs;

DROP INDEX IF EXISTS evo.tasks_domain_idx;
DROP TABLE IF EXISTS evo.tasks;

DROP SCHEMA IF EXISTS evo;
