-- 0006_skills_rae.down.sql
DROP TABLE IF EXISTS evo.skill_rae_traces;

ALTER TABLE evo.skills
    DROP COLUMN IF EXISTS rae_indexed_at,
    DROP COLUMN IF EXISTS description_embedding,
    DROP COLUMN IF EXISTS skill_embedding,
    DROP COLUMN IF EXISTS skill_text,
    DROP COLUMN IF EXISTS community_id;

DROP TABLE IF EXISTS evo.skill_communities;
DROP TABLE IF EXISTS evo.skill_subunit_edges;
DROP TABLE IF EXISTS evo.skill_subunits;
