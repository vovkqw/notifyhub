-- +goose Up

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE templates (
    slug text PRIMARY KEY,
    channel text NOT NULL,
    subject text NOT NULL,
    body text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT templates_slug_not_empty CHECK (btrim(slug) <> ''),
    CONSTRAINT templates_channel_email CHECK (channel = 'email'),
    CONSTRAINT templates_subject_not_empty CHECK (btrim(subject) <> ''),
    CONSTRAINT templates_body_not_empty CHECK (btrim(body) <> '')
);

CREATE TABLE webhook_endpoints (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    url text NOT NULL,
    secret_nonce bytea NOT NULL,
    secret_ciphertext bytea NOT NULL,
    enabled boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT webhook_endpoints_url_length CHECK (char_length(url) BETWEEN 8 AND 2048),
    CONSTRAINT webhook_endpoints_secret_nonce_length CHECK (octet_length(secret_nonce) = 12)
);

CREATE TABLE notifications (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    channel text NOT NULL,
    email text,
    webhook_endpoint_id uuid REFERENCES webhook_endpoints (id),
    template_slug text REFERENCES templates (slug),
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    status text NOT NULL,
    scheduled_at timestamptz NOT NULL DEFAULT now(),
    attempts integer NOT NULL DEFAULT 0,
    last_error text,
    delivered_at timestamptz,
    canceled_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT notifications_channel_check CHECK (channel IN ('email', 'webhook')),
    CONSTRAINT notifications_status_check CHECK (
        status IN ('pending', 'scheduled', 'retrying', 'delivered', 'failed', 'dead', 'canceled')
    ),
    CONSTRAINT notifications_attempts_nonnegative CHECK (attempts >= 0),
    CONSTRAINT notifications_target_check CHECK (
        (
            channel = 'email'
            AND email IS NOT NULL
            AND btrim(email) <> ''
            AND template_slug IS NOT NULL
            AND btrim(template_slug) <> ''
            AND webhook_endpoint_id IS NULL
        )
        OR
        (
            channel = 'webhook'
            AND webhook_endpoint_id IS NOT NULL
            AND email IS NULL
            AND template_slug IS NULL
        )
    ),
    CONSTRAINT notifications_payload_size_check CHECK (octet_length(payload::text) <= 32768)
);

CREATE TABLE notification_attempts (
    id bigserial PRIMARY KEY,
    notification_id uuid NOT NULL REFERENCES notifications (id) ON DELETE CASCADE,
    attempt_no integer NOT NULL,
    outcome text NOT NULL,
    provider_status integer,
    error text,
    duration_ms integer,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    CONSTRAINT notification_attempts_attempt_no_positive CHECK (attempt_no > 0),
    CONSTRAINT notification_attempts_outcome_check CHECK (
        outcome IN ('success', 'transient_error', 'permanent_error', 'canceled')
    ),
    CONSTRAINT notification_attempts_duration_nonnegative CHECK (duration_ms IS NULL OR duration_ms >= 0),
    CONSTRAINT notification_attempts_notification_id_attempt_no_key UNIQUE (notification_id, attempt_no)
);

CREATE TABLE outbox (
    id bigserial PRIMARY KEY,
    -- message_id is the stable delivery ID, not a unique event ID. Retry and
    -- DLQ events for the same delivery deliberately reuse it, so it must not
    -- have a UNIQUE constraint and must never be defaulted: every insert
    -- supplies the delivery ID explicitly. outbox.id identifies the event.
    message_id uuid NOT NULL,
    aggregate_type text NOT NULL,
    aggregate_id uuid NOT NULL,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    trace_parent text,
    available_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    attempts integer NOT NULL DEFAULT 0,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT outbox_event_type_check CHECK (event_type IN ('delivery', 'retry', 'dlq')),
    CONSTRAINT outbox_attempts_nonnegative CHECK (attempts >= 0)
);

CREATE TABLE idempotency_keys (
    key text PRIMARY KEY,
    request_hash bytea NOT NULL,
    notification_id uuid NOT NULL REFERENCES notifications (id) ON DELETE CASCADE,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    CONSTRAINT idempotency_keys_key_not_empty CHECK (key <> ''),
    CONSTRAINT idempotency_keys_request_hash_length CHECK (octet_length(request_hash) = 32),
    CONSTRAINT idempotency_keys_expires_after_created CHECK (expires_at > created_at)
);

-- +goose Down

DROP TABLE idempotency_keys;
DROP TABLE outbox;
DROP TABLE notification_attempts;
DROP TABLE notifications;
DROP TABLE webhook_endpoints;
DROP TABLE templates;
