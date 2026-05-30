-- 0018_projects_host.up.sql
-- Host-aware projects. A project folder lives on a specific host (the local
-- machine, a Pi, blackwell, etc.), so the file-tree browser and persistent
-- terminals know where to reach it. Existing rows predate this column and are
-- all local, so the default is the empty string: the apiserver
-- (platform/dashboard/apiserver/projects_endpoints.go) treats '' as the local
-- host for back-compat, no data backfill required.

ALTER TABLE evo.projects ADD COLUMN host TEXT NOT NULL DEFAULT '';
