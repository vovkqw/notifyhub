-- +goose Up

ALTER TABLE outbox
    ADD COLUMN claimed_at timestamptz,
    ADD COLUMN claimed_by text;

-- Покрывает выборку готовых к захвату событий.
CREATE INDEX outbox_claim_idx ON outbox (available_at, id)
WHERE published_at IS NULL AND claimed_at IS NULL;

-- +goose Down

DROP INDEX IF EXISTS outbox_claim_idx;

ALTER TABLE outbox
    DROP COLUMN IF EXISTS claimed_by,
    DROP COLUMN IF EXISTS claimed_at;
