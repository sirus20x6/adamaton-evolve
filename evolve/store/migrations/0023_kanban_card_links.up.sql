-- 0023_kanban_card_links.up.sql
-- First-class card relationships for dependency-aware agent work.

CREATE TABLE evo.kanban_card_links (
    source_card_id TEXT NOT NULL REFERENCES evo.kanban_cards(id) ON DELETE CASCADE,
    target_card_id TEXT NOT NULL REFERENCES evo.kanban_cards(id) ON DELETE CASCADE,
    link_type      TEXT NOT NULL DEFAULT 'blocks',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source_card_id, target_card_id, link_type),
    CONSTRAINT kanban_card_links_no_self
        CHECK (source_card_id <> target_card_id),
    CONSTRAINT kanban_card_links_type_check
        CHECK (link_type IN ('blocks', 'relates'))
);

CREATE INDEX kanban_card_links_target_idx
    ON evo.kanban_card_links (target_card_id, link_type);

CREATE INDEX kanban_card_links_source_idx
    ON evo.kanban_card_links (source_card_id, link_type);
