-- name: CreateWebhookEndpoint :one
INSERT INTO webhook_endpoints (
    id,
    url,
    secret_nonce,
    secret_ciphertext
) VALUES (
    COALESCE(sqlc.narg('id')::uuid, gen_random_uuid()),
    sqlc.arg('url'),
    sqlc.arg('secret_nonce'),
    sqlc.arg('secret_ciphertext')
) RETURNING *;

-- name: GetWebhookEndpoint :one
SELECT *
FROM webhook_endpoints
WHERE id = sqlc.arg('id');

-- name: ListWebhookEndpoints :many
SELECT *
FROM webhook_endpoints
ORDER BY created_at DESC, id DESC;

-- name: DisableWebhookEndpoint :one
UPDATE webhook_endpoints
SET enabled = false,
    updated_at = CASE WHEN enabled THEN now() ELSE updated_at END
WHERE id = sqlc.arg('id')
RETURNING *;

-- name: CountWebhookEndpoints :one
SELECT count(*)
FROM webhook_endpoints;

-- name: LockWebhookEndpointsLimit :exec
SELECT pg_advisory_xact_lock(hashtextextended('webhook_endpoints_limit', 0));
