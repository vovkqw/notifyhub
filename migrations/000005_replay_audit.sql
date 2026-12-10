-- +goose Up

CREATE TABLE replay_audit (
    id bigserial PRIMARY KEY,
    notification_id uuid NOT NULL REFERENCES notifications (id) ON DELETE CASCADE,
    original_message_id uuid NOT NULL,
    new_message_id uuid NOT NULL,
    actor text NOT NULL,
    reason text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT replay_audit_actor_not_empty CHECK (btrim(actor) <> ''),
    CONSTRAINT replay_audit_reason_not_empty CHECK (btrim(reason) <> '')
);

-- Индекс для очистки старых записей janitor-ом.
CREATE INDEX replay_audit_created_at_idx ON replay_audit (created_at);

-- Индекс для истории replay по уведомлению.
CREATE INDEX replay_audit_notification_created_at_idx ON replay_audit (notification_id, created_at DESC);

-- +goose Down

DROP INDEX IF EXISTS replay_audit_notification_created_at_idx;
DROP INDEX IF EXISTS replay_audit_created_at_idx;

DROP TABLE IF EXISTS replay_audit;
