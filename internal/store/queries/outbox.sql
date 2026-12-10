-- name: CreateOutboxEvent :one
INSERT INTO outbox (
    message_id,
    aggregate_type,
    aggregate_id,
    event_type,
    payload,
    trace_parent,
    available_at
) VALUES (
    sqlc.arg('message_id'),
    sqlc.arg('aggregate_type'),
    sqlc.arg('aggregate_id'),
    sqlc.arg('event_type'),
    sqlc.arg('payload'),
    sqlc.narg('trace_parent'),
    sqlc.arg('available_at')
) RETURNING *;

-- name: ClaimOutbox :many
UPDATE outbox
SET claimed_at = now(), claimed_by = sqlc.arg('claimed_by')
WHERE id IN (
  SELECT id FROM outbox
  WHERE published_at IS NULL
    AND claimed_at IS NULL
    AND available_at <= now()
  ORDER BY available_at, id
  LIMIT sqlc.arg('batch_size')::int
  FOR UPDATE SKIP LOCKED
)
RETURNING *;

-- name: MarkOutboxPublished :execrows
UPDATE outbox
SET published_at = now(),
    last_error = NULL,
    claimed_at = NULL,
    claimed_by = NULL
WHERE id = sqlc.arg('id')
  AND published_at IS NULL;

-- name: MarkOutboxFailed :execrows
UPDATE outbox
SET attempts = attempts + 1,
    last_error = sqlc.arg('last_error'),
    available_at = sqlc.arg('available_at'),
    claimed_at = NULL,
    claimed_by = NULL
WHERE id = sqlc.arg('id')
  AND published_at IS NULL;

-- name: ReleaseStaleOutboxClaims :execrows
UPDATE outbox
SET claimed_at = NULL,
    claimed_by = NULL
WHERE published_at IS NULL
  AND claimed_at IS NOT NULL
  AND claimed_at < sqlc.arg('stale_before')::timestamptz;

-- name: MarkNotificationPending :execrows
UPDATE notifications
SET status = 'pending',
    updated_at = now()
WHERE id = sqlc.arg('id')
  AND status = 'scheduled';

-- name: CountPendingOutbox :one
SELECT count(*) FROM outbox WHERE published_at IS NULL;

-- name: OldestDueOutboxAgeSeconds :one
SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(available_at)), 0)::double precision
FROM outbox
WHERE published_at IS NULL
  AND available_at <= now();

-- name: TryOutboxJanitorLock :one
SELECT pg_try_advisory_xact_lock(hashtextextended('outbox_janitor', 0));

-- name: DeletePublishedOutboxBefore :execrows
DELETE FROM outbox
WHERE published_at IS NOT NULL
  AND published_at < sqlc.arg('before');
