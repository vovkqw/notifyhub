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

-- name: LockDueOutbox :many
SELECT *
FROM outbox
WHERE published_at IS NULL
  AND available_at <= now()
ORDER BY available_at, id
LIMIT sqlc.arg('batch_size')::int
FOR UPDATE SKIP LOCKED;

-- name: MarkOutboxPublished :execrows
UPDATE outbox
SET published_at = now(),
    last_error = NULL
WHERE id = sqlc.arg('id')
  AND published_at IS NULL;

-- name: MarkOutboxFailed :execrows
UPDATE outbox
SET attempts = attempts + 1,
    last_error = sqlc.arg('last_error'),
    available_at = sqlc.arg('available_at')
WHERE id = sqlc.arg('id')
  AND published_at IS NULL;

-- name: DeletePublishedOutboxBefore :execrows
DELETE FROM outbox
WHERE published_at IS NOT NULL
  AND published_at < sqlc.arg('before');
