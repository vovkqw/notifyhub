-- name: ResetNotificationForReplay :one
UPDATE notifications
SET status = 'pending',
    attempts = 0,
    last_error = NULL,
    updated_at = now()
WHERE id = sqlc.arg('id')
  AND status IN ('failed', 'dead')
RETURNING id, channel;

-- name: CreateReplayAudit :exec
INSERT INTO replay_audit (
    notification_id,
    original_message_id,
    new_message_id,
    actor,
    reason
) VALUES (
    sqlc.arg('notification_id'),
    sqlc.arg('original_message_id'),
    sqlc.arg('new_message_id'),
    sqlc.arg('actor'),
    sqlc.arg('reason')
);

-- name: DeleteReplayAuditBefore :execrows
DELETE FROM replay_audit
WHERE created_at < sqlc.arg('before')::timestamptz;
