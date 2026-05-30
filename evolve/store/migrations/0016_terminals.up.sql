-- 0016_terminals.up.sql
-- Persistent terminal sessions for the dashboard "Projects" feature. Each row
-- mirrors a long-lived `tmux` session whose shell survives a page reload, a
-- network drop, and an apiserver restart/crash. The apiserver
-- (platform/dashboard/apiserver/projects_endpoints.go) owns reads + writes:
-- POST creates a row + `tmux new-session`, the websocket bridge attaches to it,
-- DELETE runs `tmux kill-session` and flips status to 'dead'. On boot a
-- reconciler reconciles this table against `tmux ls` (vanished -> 'dead') and a
-- ~60s reaper kills sessions whose project row is gone.
--
-- `id` is the tmux session name ("adam-"+uuid), so the row and the tmux session
-- share a key. `project_id` cascades: unregistering a project drops its
-- terminals. `status` tracks live/dead so the reconciler and the UI agree on
-- which sessions are still attachable.

CREATE TABLE evo.terminal_sessions (
    id            TEXT PRIMARY KEY,
    project_id    TEXT NOT NULL REFERENCES evo.projects(id) ON DELETE CASCADE,
    tmux_session  TEXT,
    title         TEXT NOT NULL DEFAULT 'shell',
    command       TEXT NOT NULL DEFAULT 'bash',
    cwd           TEXT,
    status        TEXT NOT NULL DEFAULT 'live',
    cols          INT  NOT NULL DEFAULT 120,
    rows          INT  NOT NULL DEFAULT 40,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ended_at      TIMESTAMPTZ,
    CONSTRAINT terminal_sessions_status_check
        CHECK (status IN ('live', 'dead'))
);

CREATE INDEX terminal_sessions_project_idx ON evo.terminal_sessions (project_id, status);
