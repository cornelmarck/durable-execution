-- name: CreateRun :one
INSERT INTO runs (task_id, attempt, scheduled_at)
VALUES ($1, $2, $3)
RETURNING *;

-- name: ExpireClaims :many
-- Fails the queue's runs whose claim expired before the worker completed or
-- failed them, so that an expired claim uses up an attempt like a failure
-- does. The caller schedules the next attempt or fails the task.
UPDATE runs
SET status = 'failed', error = 'claim expired', completed_at = now()
WHERE id IN (
    SELECT r.id
    FROM runs r
    JOIN tasks t ON t.id = r.task_id
    WHERE t.queue_id = @queue_id
      AND r.status = 'claimed'
      AND r.claim_expires_at <= now()
    FOR UPDATE OF r SKIP LOCKED
)
RETURNING id, task_id, attempt;

-- name: ClaimRuns :many
-- Claims pending runs of pending tasks. The task's typed JSONB columns are
-- loaded separately (GetTaskOptions), so a row that fails to decode can be
-- told apart from the rest of the batch.
UPDATE runs
SET status = 'claimed',
    claimed_at = now(),
    claim_expires_at = now() + make_interval(secs => @claim_timeout_seconds::int)
FROM tasks t
WHERE t.id = runs.task_id
  AND runs.id IN (
    -- Locks the runs to claim; SKIP LOCKED lets concurrent claimers take
    -- different runs instead of blocking on each other.
    SELECT r.id
    FROM runs r
    JOIN tasks qt ON qt.id = r.task_id
    WHERE qt.queue_id = @queue_id
      AND qt.status = 'pending'
      AND r.status = 'pending'
      AND (r.scheduled_at IS NULL OR r.scheduled_at <= now())
    ORDER BY r.created_at ASC
    FOR UPDATE OF r SKIP LOCKED
    LIMIT sqlc.arg('limit')
  )
RETURNING runs.*,
    t.task_name AS task_name,
    t.params AS task_params,
    t.max_attempts AS task_max_attempts;

-- name: CompleteRun :exec
UPDATE runs
SET status = 'completed', result = $2, completed_at = now()
WHERE id = $1;

-- name: FailRun :exec
UPDATE runs
SET status = 'failed', error = $2, completed_at = now()
WHERE id = $1;

-- name: ScheduleRun :exec
UPDATE runs
SET scheduled_at = $2
WHERE id = $1;

-- name: SetRunSleeping :exec
UPDATE runs
SET status = 'sleeping',
    waiting_event_name = $2,
    waiting_step_name = $3,
    waiting_timeout_at = $4
WHERE id = $1;

-- name: WakeRunsByEvent :many
UPDATE runs
SET status = 'pending',
    waiting_event_name = NULL,
    waiting_step_name = NULL,
    waiting_timeout_at = NULL
WHERE status = 'sleeping' AND waiting_event_name = $1
RETURNING *;

-- name: GetRun :one
SELECT * FROM runs WHERE id = $1;

-- name: GetRunsByTask :many
SELECT * FROM runs WHERE task_id = $1 ORDER BY attempt ASC;

-- name: ListRuns :many
SELECT r.id, r.task_id, r.attempt, r.status, r.error, r.created_at, r.completed_at
FROM runs r
WHERE (r.task_id = sqlc.narg('task_id') OR sqlc.narg('task_id') IS NULL)
  AND (r.status::text = sqlc.narg('status') OR sqlc.narg('status') IS NULL)
  AND (sqlc.narg('cursor_id')::uuid IS NULL OR r.id < sqlc.narg('cursor_id')::uuid)
ORDER BY r.id DESC
LIMIT sqlc.arg('lim');

-- name: ExpireTimedOutWaiters :many
UPDATE runs
SET status = 'failed', error = 'wait timeout expired', completed_at = now()
WHERE status = 'sleeping' AND waiting_timeout_at <= now()
RETURNING *;

-- name: CleanupCompletedRuns :exec
DELETE FROM runs
WHERE status IN ('completed', 'failed')
  AND completed_at < now() - make_interval(secs => @ttl_seconds::int);
