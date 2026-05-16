-- 0003_skills_drift.down.sql
DROP INDEX IF EXISTS evo.skills_drift_idx;
ALTER TABLE evo.skills DROP COLUMN IF EXISTS drift_detected;
