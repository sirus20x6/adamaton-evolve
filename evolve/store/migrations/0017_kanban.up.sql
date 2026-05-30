-- 0017_kanban.up.sql
-- Per-project Kanban board used for agent orchestration. Four tables in the
-- platform-owned `evo` schema: boards, columns, cards, comments. The apiserver
-- (platform/dashboard/apiserver/projects_endpoints.go) owns reads + writes; the
-- delegator-mcp `kanban_*` tools reach this data only through the apiserver REST
-- API, never by touching Postgres directly.
--
-- The visual board column (column_id/position) is tracked separately from
-- orchestration state (claim_status/claimed_by/claim_token): the UI reads the
-- column, the orchestrator reads claim_status. The "Ready" column
-- (is_ready=true) is the contract between the two worlds.
--
-- All four tables cascade off evo.projects(id), so unregistering a project tears
-- down its board. card.board_id is denormalized (also reachable via column_id)
-- so the ready-cards and claim queries can filter by board without a join.
-- claim_token is a server-minted UUID handed to whoever claimed a card; move /
-- complete / release require it to match.

CREATE TABLE evo.kanban_boards (
    id          TEXT PRIMARY KEY,
    project_id  TEXT NOT NULL REFERENCES evo.projects(id) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    created_by  TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE evo.kanban_columns (
    id          TEXT PRIMARY KEY,
    board_id    TEXT NOT NULL REFERENCES evo.kanban_boards(id) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    position    INT NOT NULL,
    is_ready    BOOLEAN NOT NULL DEFAULT FALSE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE evo.kanban_cards (
    id              TEXT PRIMARY KEY,
    column_id       TEXT NOT NULL REFERENCES evo.kanban_columns(id) ON DELETE CASCADE,
    board_id        TEXT NOT NULL REFERENCES evo.kanban_boards(id)  ON DELETE CASCADE,
    title           TEXT NOT NULL,
    body            TEXT NOT NULL DEFAULT '',
    priority        TEXT NOT NULL DEFAULT 'normal',
    difficulty      TEXT NOT NULL DEFAULT 'medium',
    position        INT NOT NULL,
    claim_status    TEXT NOT NULL DEFAULT 'unclaimed',
    claimed_by      TEXT,
    claim_token     UUID,
    claimed_at      TIMESTAMPTZ,
    result_task_id  TEXT,
    result_summary  TEXT,
    result_pr_url   TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT kanban_cards_claim_status_check
        CHECK (claim_status IN ('unclaimed', 'claimed', 'done', 'failed'))
);

CREATE INDEX cards_column_idx ON evo.kanban_cards (column_id, position);
CREATE INDEX cards_claim_idx  ON evo.kanban_cards (board_id, claim_status, claimed_at);

CREATE TABLE evo.kanban_comments (
    id          TEXT PRIMARY KEY,
    card_id     TEXT NOT NULL REFERENCES evo.kanban_cards(id) ON DELETE CASCADE,
    author      TEXT NOT NULL,
    text        TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
