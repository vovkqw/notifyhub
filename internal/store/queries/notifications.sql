-- name: CreateNotification :one
INSERT INTO notifications (
    channel,
    email,
    webhook_endpoint_id,
    template_slug,
    payload,
    status,
    scheduled_at
) VALUES (
    sqlc.arg('channel'),
    sqlc.narg('email'),
    sqlc.narg('webhook_endpoint_id'),
    sqlc.narg('template_slug'),
    sqlc.arg('payload'),
    sqlc.arg('status'),
    sqlc.arg('scheduled_at')
) RETURNING *;

-- name: GetNotification :one
SELECT *
FROM notifications
WHERE id = sqlc.arg('id');

-- name: ListNotifications :many
SELECT *
FROM notifications
WHERE (sqlc.narg('status')::text IS NULL OR status = sqlc.narg('status')::text)
  AND (sqlc.narg('channel')::text IS NULL OR channel = sqlc.narg('channel')::text)
  AND (
      (created_at, id) < (
          COALESCE(sqlc.narg('cursor_created_at')::timestamptz, 'infinity'::timestamptz),
          COALESCE(sqlc.narg('cursor_id')::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid)
      )
  )
ORDER BY created_at DESC, id DESC
LIMIT sqlc.arg('page_size')::int;

-- name: CancelNotification :one
UPDATE notifications
SET status = 'canceled',
    canceled_at = now(),
    updated_at = now()
WHERE id = sqlc.arg('id')
  AND status IN ('pending', 'scheduled', 'retrying')
RETURNING *;

-- name: UpdateNotificationResult :execrows
UPDATE notifications
SET status = sqlc.arg('status'),
    attempts = sqlc.arg('attempts'),
    last_error = sqlc.narg('last_error'),
    delivered_at = CASE
        WHEN sqlc.arg('status')::text = 'delivered' THEN now()
        ELSE delivered_at
    END,
    updated_at = now()
WHERE id = sqlc.arg('id')
  AND status IN ('pending', 'scheduled', 'retrying');

-- name: CreateNotificationAttempt :one
INSERT INTO notification_attempts (
    notification_id,
    attempt_no,
    outcome,
    provider_status,
    error,
    duration_ms,
    started_at,
    finished_at
) VALUES (
    sqlc.arg('notification_id'),
    sqlc.arg('attempt_no'),
    sqlc.arg('outcome'),
    sqlc.narg('provider_status'),
    sqlc.narg('error'),
    sqlc.narg('duration_ms'),
    sqlc.arg('started_at'),
    sqlc.narg('finished_at')
) RETURNING *;

-- name: CreateNotificationAttemptIgnoreConflict :execrows
INSERT INTO notification_attempts (
    notification_id,
    attempt_no,
    outcome,
    provider_status,
    error,
    duration_ms,
    started_at,
    finished_at
) VALUES (
    sqlc.arg('notification_id'),
    sqlc.arg('attempt_no'),
    sqlc.arg('outcome'),
    sqlc.narg('provider_status'),
    sqlc.narg('error'),
    sqlc.narg('duration_ms'),
    sqlc.arg('started_at'),
    sqlc.narg('finished_at')
) ON CONFLICT (notification_id, attempt_no) DO NOTHING;

-- name: ListNotificationAttempts :many
SELECT *
FROM notification_attempts
WHERE notification_id = sqlc.arg('notification_id')
ORDER BY attempt_no;
