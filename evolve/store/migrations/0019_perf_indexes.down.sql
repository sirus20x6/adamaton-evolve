-- 0019_perf_indexes.down.sql
-- Drops the 7 perf indexes added in 0019_perf_indexes.up.sql (reverse order).

DROP INDEX IF EXISTS evo.research_evidence_source_idx;
DROP INDEX IF EXISTS evo.research_artifacts_trace_idx;
DROP INDEX IF EXISTS evo.llm_traces_created_at_idx;
DROP INDEX IF EXISTS evo.skill_usages_used_at_idx;
DROP INDEX IF EXISTS evo.jobs_queue_status_idx;
DROP INDEX IF EXISTS evo.insights_tags_gin_idx;
DROP INDEX IF EXISTS evo.programs_parent_idx;
