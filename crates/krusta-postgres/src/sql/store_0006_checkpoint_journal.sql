-- Checkpoints record how far the run journal is included in their state and the version
-- of the state's shape (RFC 0012). Checkpoints of earlier releases have no journal
-- position and state version 0.
ALTER TABLE krusta_checkpoints
    ADD COLUMN IF NOT EXISTS journal_seq BIGINT CHECK (journal_seq >= 0),
    ADD COLUMN IF NOT EXISTS state_version BIGINT NOT NULL DEFAULT 0
        CHECK (state_version BETWEEN 0 AND 4294967295);
