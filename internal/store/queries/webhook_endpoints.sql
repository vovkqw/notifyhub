-- name: CreateWebhookEndpoint :one
INSERT INTO webhook_endpoints (
    url,
    secret_nonce,
    secret_ciphertext
) VALUES (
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
    updated_at = now()
WHERE id = sqlc.arg('id')
RETURNING *;

-- name: CountWebhookEndpoints :one
SELECT count(*)
FROM webhook_endpoints;
