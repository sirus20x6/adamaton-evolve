-- 0022_kanban_card_archive.up.sql
-- Soft-archive completed Kanban cards so busy boards can hide old done work
-- without losing execution metadata, PR links, or comments.

ALTER TABLE evo.kanban_cards
    ADD COLUMN archived_at TIMESTAMPTZ;

CREATE INDEX cards_active_board_idx
    ON evo.kanban_cards (board_id, column_id, position)
    WHERE archived_at IS NULL;

CREATE INDEX cards_archived_board_idx
    ON evo.kanban_cards (board_id, archived_at DESC)
    WHERE archived_at IS NOT NULL;
