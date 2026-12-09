-- +goose Up

CREATE INDEX notifications_created_at_id_idx ON notifications (created_at DESC, id DESC);
CREATE INDEX notifications_status_created_at_id_idx ON notifications (status, created_at DESC, id DESC);
CREATE INDEX notifications_channel_created_at_id_idx ON notifications (channel, created_at DESC, id DESC);

CREATE INDEX outbox_due_idx ON outbox (available_at, id) WHERE published_at IS NULL;
CREATE INDEX outbox_message_id_idx ON outbox (message_id);

CREATE INDEX idempotency_keys_expires_at_idx ON idempotency_keys (expires_at);

-- +goose Down

DROP INDEX IF EXISTS idempotency_keys_expires_at_idx;
DROP INDEX IF EXISTS outbox_message_id_idx;
DROP INDEX IF EXISTS outbox_due_idx;
DROP INDEX IF EXISTS notifications_channel_created_at_id_idx;
DROP INDEX IF EXISTS notifications_status_created_at_id_idx;
DROP INDEX IF EXISTS notifications_created_at_id_idx;
