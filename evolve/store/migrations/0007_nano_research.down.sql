-- 0007_nano_research.down.sql
-- Reverse order of up so FKs unwind cleanly.

DROP TABLE IF EXISTS evo.distill_candidates;
DROP TABLE IF EXISTS evo.research_artifacts;
DROP TABLE IF EXISTS evo.research_runs;
DROP TABLE IF EXISTS evo.llm_traces;
DROP TABLE IF EXISTS evo.llm_sessions;
DROP TABLE IF EXISTS evo.models;
