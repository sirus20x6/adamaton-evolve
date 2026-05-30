-- 0019_perf_indexes.up.sql
-- Adds 7 missing btree/GIN indexes that cover hot query patterns:
--   programs(parent_id)           — lineage traversal (child→parent walk)
--   insights USING gin (tags)     — tag-overlap filtering in MemoryQueryActivity
--   jobs(assigned_queue, status)  — queue-scoped dispatch scans
--   skill_usages(used_at)         — 24h rollup queries in skill-feedback pipeline
--   llm_traces(created_at)        — recent-trace window scans by harvester
--   research_artifacts(trace_id)  — artifact→trace join (informational non-FK)
--   research_evidence(source_id)  — evidence lookups by source across claims

CREATE INDEX IF NOT EXISTS programs_parent_idx
    ON evo.programs (parent_id)
    WHERE parent_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS insights_tags_gin_idx
    ON evo.insights USING GIN (tags);

CREATE INDEX IF NOT EXISTS jobs_queue_status_idx
    ON evo.jobs (assigned_queue, status)
    WHERE assigned_queue IS NOT NULL;

CREATE INDEX IF NOT EXISTS skill_usages_used_at_idx
    ON evo.skill_usages (used_at);

CREATE INDEX IF NOT EXISTS llm_traces_created_at_idx
    ON evo.llm_traces (created_at);

CREATE INDEX IF NOT EXISTS research_artifacts_trace_idx
    ON evo.research_artifacts (trace_id)
    WHERE trace_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS research_evidence_source_idx
    ON evo.research_evidence (source_id);
