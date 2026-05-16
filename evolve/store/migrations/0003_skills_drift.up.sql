-- 0003_skills_drift.up.sql
-- Adds a drift flag set by the daily CheckAllSkillSourcesWorkflow
-- (skills/workflows/check_source.go). When a skill's source_url
-- re-fetches to a different sha than source_sha, the workflow flips
-- this to TRUE so the UI can surface it as an unread "needs review"
-- entry. Cleared by the user via accept/keep in the check-source modal.
ALTER TABLE evo.skills
    ADD COLUMN IF NOT EXISTS drift_detected BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS skills_drift_idx
    ON evo.skills (drift_detected)
    WHERE drift_detected = TRUE;
