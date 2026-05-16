-- 0011_skill_community_hierarchy.up.sql
-- Adds multi-level hierarchy to evo.skill_communities so the
-- UMAP+HDBSCAN clustering pipeline (replacing the prior K-means
-- one-level clusterer) can persist a navigable tree:
--
--   level 0 = broad community  (root)
--   level 1 = medium community
--   level 2 = leaf community   (most specific; evo.skills.community_id
--                               continues to point here)
--
-- parent_community_id is a self-FK that walks up the tree. A recursive
-- CTE on (skill -> leaf -> mid -> root) gives callers the full chain
-- in one query.
--
-- tree_id groups all communities from a single clustering run, so a
-- new run can be inserted under a fresh tree_id, leaf assignments
-- swapped atomically on evo.skills.community_id, and the prior tree
-- deleted in a follow-up — no orphan rows mid-swap.
--
-- evo.skills.community_noise flags skills that HDBSCAN labelled as
-- noise at the leaf level. These have community_id = NULL but the
-- distinction matters for diagnostics (a skill with no community
-- because it's a singleton in embedding space is different from one
-- still awaiting indexing).

ALTER TABLE evo.skill_communities
    ADD COLUMN IF NOT EXISTS parent_community_id UUID
        REFERENCES evo.skill_communities(id) ON DELETE CASCADE,
    ADD COLUMN IF NOT EXISTS level INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS tree_id UUID NOT NULL DEFAULT gen_random_uuid();

CREATE INDEX IF NOT EXISTS skill_communities_parent_idx
    ON evo.skill_communities (parent_community_id);

CREATE INDEX IF NOT EXISTS skill_communities_tree_level_idx
    ON evo.skill_communities (tree_id, level);

ALTER TABLE evo.skills
    ADD COLUMN IF NOT EXISTS community_noise BOOLEAN NOT NULL DEFAULT FALSE;

-- Partial index: only TRUE rows are interesting (the column is FALSE for
-- the overwhelming majority of skills).
CREATE INDEX IF NOT EXISTS skills_noise_idx
    ON evo.skills (community_noise) WHERE community_noise = TRUE;
