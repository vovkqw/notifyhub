-- name: GetTemplate :one
SELECT *
FROM templates
WHERE slug = sqlc.arg('slug');
