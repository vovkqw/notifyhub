-- name: GetIdempotencyKey :one
SELECT *
FROM idempotency_keys
WHERE key = sqlc.arg('key');

-- name: CreateIdempotencyKey :one
INSERT INTO idempotency_keys (
    key,
    request_hash,
    notification_id,
    expires_at
) VALUES (
    sqlc.arg('key'),
    sqlc.arg('request_hash'),
    sqlc.arg('notification_id'),
    sqlc.arg('expires_at')
) RETURNING *;

-- name: DeleteExpiredIdempotencyKeys :execrows
DELETE FROM idempotency_keys
WHERE expires_at <= now();
