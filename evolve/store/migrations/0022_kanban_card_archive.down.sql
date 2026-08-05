-- 0022_kanban_card_archive.down.sql

DROP INDEX IF EXISTS evo.cards_archived_board_idx;
DROP INDEX IF EXISTS evo.cards_active_board_idx;

ALTER TABLE evo.kanban_cards
    DROP COLUMN IF EXISTS archived_at;
