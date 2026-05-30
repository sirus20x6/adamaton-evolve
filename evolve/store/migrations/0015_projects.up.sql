-- 0015_projects.up.sql
-- Projects registry for the dashboard "Projects" sidebar feature. A project
-- is a host folder — usually a git repo, sometimes a nested git worktree or
-- submodule. The file-tree browser, persistent terminals, and per-project
-- Kanban board all hang off projects.id (later migrations: 0016_terminals,
-- 0017_kanban). The apiserver (platform/dashboard/apiserver/projects_endpoints.go)
-- owns reads + writes; nothing else touches this table.
--
-- `path` is the canonical absolute host path and is UNIQUE so registering the
-- same folder twice 409s instead of duplicating. `type` records how the folder
-- relates to git so the UI can badge it. `parent_id` is a self-FK for nesting
-- (a worktree/submodule registered under its parent repo); ON DELETE SET NULL
-- so unregistering a parent doesn't cascade away its children.

CREATE TABLE evo.projects (
    id               TEXT PRIMARY KEY,
    path             TEXT NOT NULL UNIQUE,
    display_name     TEXT NOT NULL,
    type             TEXT NOT NULL DEFAULT 'git-repo',
    git_remote       TEXT,
    parent_id        TEXT REFERENCES evo.projects(id) ON DELETE SET NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_accessed_at TIMESTAMPTZ,
    CONSTRAINT projects_type_check
        CHECK (type IN ('git-repo', 'worktree', 'submodule', 'folder'))
);

CREATE INDEX projects_parent_idx ON evo.projects (parent_id);
