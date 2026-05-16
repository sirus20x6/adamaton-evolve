-- 0011_skill_community_hierarchy.down.sql

DROP INDEX IF EXISTS evo.skills_noise_idx;
ALTER TABLE evo.skills DROP COLUMN IF EXISTS community_noise;

DROP INDEX IF EXISTS evo.skill_communities_tree_level_idx;
DROP INDEX IF EXISTS evo.skill_communities_parent_idx;
ALTER TABLE evo.skill_communities
    DROP COLUMN IF EXISTS tree_id,
    DROP COLUMN IF EXISTS level,
    DROP COLUMN IF EXISTS parent_community_id;
