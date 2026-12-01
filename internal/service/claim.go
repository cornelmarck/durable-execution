package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	apiv1 "github.com/cornelmarck/durable-execution/api/v1"
	db "github.com/cornelmarck/durable-execution/internal/db"
	dbgen "github.com/cornelmarck/durable-execution/internal/db/gen"
)

// claimRuns claims up to limit runs from a queue, in two transactions:
//
//  1. Runs whose claim expired are failed, which uses up an attempt: the next
//     attempt is scheduled, or the task fails if it has none left. Without
//     this, a run whose worker keeps crashing would be reclaimed forever.
//  2. Pending runs are claimed and their tasks' typed JSONB columns loaded. A
//     task whose stored data can't be decoded is failed permanently, since
//     retrying can't fix it, and its run is left out of the result. Without
//     this, the decode error would fail every claim that includes the run.
//
// Step 1 commits first so that a retry it schedules without delay is
// claimable in step 2: ClaimRuns compares scheduled_at with now(), which in
// Postgres is the time its transaction started.
func (s *Service) claimRuns(ctx context.Context, queueID pgtype.UUID, limit, claimTimeoutSeconds int32) ([]apiv1.ClaimedTask, error) {
	if err := s.store.ExecTx(ctx, func(q dbgen.Querier) error {
		return expireClaims(ctx, q, queueID)
	}); err != nil {
		return nil, fmt.Errorf("expire claims: %w", err)
	}

	var tasks []apiv1.ClaimedTask
	err := s.store.ExecTx(ctx, func(q dbgen.Querier) error {
		rows, err := q.ClaimRuns(ctx, dbgen.ClaimRunsParams{
			QueueID:             queueID,
			Limit:               limit,
			ClaimTimeoutSeconds: claimTimeoutSeconds,
		})
		if err != nil {
			return err
		}

		opts, unreadable, err := loadTaskOptions(ctx, q, rows)
		if err != nil {
			return fmt.Errorf("load task options: %w", err)
		}

		tasks = make([]apiv1.ClaimedTask, 0, len(rows))
		for _, r := range rows {
			if decodeErr, bad := unreadable[r.TaskID]; bad {
				if err := failUnreadableTask(ctx, q, r.ID, r.TaskID, decodeErr); err != nil {
					return err
				}
				continue
			}
			o := opts[r.TaskID]
			tasks = append(tasks, apiv1.ClaimedTask{
				RunID:         uuidString(r.ID),
				TaskID:        uuidString(r.TaskID),
				Attempt:       r.Attempt,
				TaskName:      r.TaskName,
				Params:        r.TaskParams,
				Headers:       o.Headers,
				RetryStrategy: retryStrategyFromDB(o.RetryStrategy),
				MaxAttempts:   r.TaskMaxAttempts,
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return tasks, nil
}

// expireClaims fails the queue's expired claims and moves each task on to its
// next attempt, or fails it if it has none left.
func expireClaims(ctx context.Context, q dbgen.Querier, queueID pgtype.UUID) error {
	expired, err := q.ExpireClaims(ctx, queueID)
	if err != nil {
		return err
	}
	for _, e := range expired {
		task, err := q.GetTask(ctx, e.TaskID)
		if errors.Is(err, db.ErrUndecodable) {
			if err := failTask(ctx, q, e.TaskID); err != nil {
				return err
			}
			slog.Warn("failed task with unreadable data", "task_id", uuidString(e.TaskID), "run_id", uuidString(e.ID), "error", err)
			continue
		}
		if err != nil {
			return err
		}
		if task.Status != dbgen.TaskStatusPending {
			// Already finished some other way; nothing left to retry.
			continue
		}
		if _, _, err := retryOrFailTask(ctx, q, task, e.Attempt); err != nil {
			return err
		}
	}
	return nil
}

// loadTaskOptions loads the typed JSONB columns of the claimed runs' tasks. It
// tries one batched query first; if any row fails to decode, it loads the
// tasks one at a time to find which ones, returning their decode errors in
// unreadable.
func loadTaskOptions(ctx context.Context, q dbgen.Querier, rows []dbgen.ClaimRunsRow) (opts map[pgtype.UUID]dbgen.GetTaskOptionsRow, unreadable map[pgtype.UUID]error, err error) {
	opts = make(map[pgtype.UUID]dbgen.GetTaskOptionsRow, len(rows))
	if len(rows) == 0 {
		return opts, nil, nil
	}

	ids := make([]pgtype.UUID, 0, len(rows))
	for _, r := range rows {
		ids = append(ids, r.TaskID)
	}

	batch, err := q.GetTaskOptions(ctx, ids)
	if err == nil {
		for _, o := range batch {
			opts[o.ID] = o
		}
		return opts, nil, nil
	}
	if !errors.Is(err, db.ErrUndecodable) {
		return nil, nil, err
	}

	unreadable = make(map[pgtype.UUID]error)
	for _, id := range ids {
		t, err := q.GetTask(ctx, id)
		switch {
		case err == nil:
			opts[id] = dbgen.GetTaskOptionsRow{ID: id, Headers: t.Headers, RetryStrategy: t.RetryStrategy}
		case errors.Is(err, db.ErrUndecodable):
			unreadable[id] = err
		default:
			return nil, nil, err
		}
	}
	return opts, unreadable, nil
}

// failUnreadableTask fails a claimed run and its task because the task's
// stored data can't be decoded.
func failUnreadableTask(ctx context.Context, q dbgen.Querier, runID, taskID pgtype.UUID, decodeErr error) error {
	if err := q.FailRun(ctx, dbgen.FailRunParams{
		ID:    runID,
		Error: pgtype.Text{String: decodeErr.Error(), Valid: true},
	}); err != nil {
		return err
	}
	if err := failTask(ctx, q, taskID); err != nil {
		return err
	}
	slog.Warn("failed task with unreadable data", "task_id", uuidString(taskID), "run_id", uuidString(runID), "error", decodeErr)
	return nil
}

// retryOrFailTask is called after a run of task failed at the given attempt.
// It schedules the next attempt and returns it, or fails the task and returns
// nil if the task has no attempts left.
func retryOrFailTask(ctx context.Context, q dbgen.Querier, task dbgen.Task, attempt int32) (*dbgen.Run, time.Time, error) {
	if attempt >= task.MaxAttempts {
		return nil, time.Time{}, failTask(ctx, q, task.ID)
	}

	at := time.Now().Add(retryDelay(task.RetryStrategy, attempt))
	next, err := q.CreateRun(ctx, dbgen.CreateRunParams{
		TaskID:      task.ID,
		Attempt:     attempt + 1,
		ScheduledAt: pgtype.Timestamptz{Time: at, Valid: true},
	})
	if err != nil {
		return nil, time.Time{}, err
	}
	return &next, at, nil
}

func failTask(ctx context.Context, q dbgen.Querier, taskID pgtype.UUID) error {
	return q.UpdateTaskStatus(ctx, dbgen.UpdateTaskStatusParams{
		ID:          taskID,
		Status:      dbgen.TaskStatusFailed,
		CompletedAt: pgtype.Timestamptz{Time: time.Now(), Valid: true},
	})
}
