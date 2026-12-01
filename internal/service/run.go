package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	apiv1 "github.com/cornelmarck/durable-execution/api/v1"
	db "github.com/cornelmarck/durable-execution/internal/db"
	dbgen "github.com/cornelmarck/durable-execution/internal/db/gen"
)

const (
	defaultRetryDelay        = time.Second
	defaultExponentialFactor = 2.0
)

const defaultRunListLimit = int32(50)

func (s *Service) ListRuns(ctx context.Context, taskID, status, cursor *string, limit int32) (*apiv1.ListRunsResponse, error) {
	if limit < 0 {
		return nil, fmt.Errorf("limit must be non-negative: %w", ErrBadRequest)
	}
	if limit == 0 {
		return &apiv1.ListRunsResponse{Runs: []apiv1.RunSummary{}}, nil
	}

	params := dbgen.ListRunsParams{
		Lim: limit + 1,
	}

	if taskID != nil {
		id, err := parseUUID(*taskID)
		if err != nil {
			return nil, fmt.Errorf("invalid task_id: %w", ErrBadRequest)
		}
		params.TaskID = id
	}

	if status != nil {
		params.Status = dbgen.NullRunStatus{RunStatus: dbgen.RunStatus(*status), Valid: true}
	}

	if cursor != nil {
		cursorID, err := parseUUID(*cursor)
		if err != nil {
			return nil, fmt.Errorf("invalid cursor: %w", ErrBadRequest)
		}
		params.CursorID = cursorID
	}

	rows, err := s.store.ListRuns(ctx, params)
	if err != nil {
		return nil, err
	}

	var nextCursor *string
	if int32(len(rows)) > limit {
		rows = rows[:limit]
		last := rows[limit-1]
		c := uuidString(last.ID)
		nextCursor = &c
	}

	runs := make([]apiv1.RunSummary, 0, len(rows))
	for _, r := range rows {
		rs := apiv1.RunSummary{
			ID:        uuidString(r.ID),
			TaskID:    uuidString(r.TaskID),
			Attempt:   r.Attempt,
			Status:    apiv1.RunStatus(r.Status),
			CreatedAt: r.CreatedAt.Time.Format(time.RFC3339),
		}
		if r.Error.Valid {
			rs.Error = &r.Error.String
		}
		if r.CompletedAt.Valid {
			s := r.CompletedAt.Time.Format(time.RFC3339)
			rs.CompletedAt = &s
		}
		runs = append(runs, rs)
	}

	return &apiv1.ListRunsResponse{Runs: runs, NextCursor: nextCursor}, nil
}

func (s *Service) CompleteRun(ctx context.Context, runID string, req apiv1.CompleteRunRequest) (*apiv1.CompleteRunResponse, error) {
	id, err := parseUUID(runID)
	if err != nil {
		return nil, fmt.Errorf("invalid run_id: %w", ErrBadRequest)
	}

	run, err := s.store.GetRun(ctx, id)
	if err != nil {
		return nil, err
	}

	err = s.store.ExecTx(ctx, func(q dbgen.Querier) error {
		if txErr := q.CompleteRun(ctx, dbgen.CompleteRunParams{
			ID:     id,
			Result: req.Result,
		}); txErr != nil {
			return txErr
		}

		now := time.Now()
		return q.UpdateTaskStatus(ctx, dbgen.UpdateTaskStatusParams{
			ID:          run.TaskID,
			Status:      dbgen.TaskStatusCompleted,
			CompletedAt: pgtype.Timestamptz{Time: now, Valid: true},
		})
	})
	if err != nil {
		return nil, err
	}

	return &apiv1.CompleteRunResponse{
		RunID:  runID,
		Status: apiv1.RunStatusCompleted,
	}, nil
}

func (s *Service) FailRun(ctx context.Context, runID string, req apiv1.FailRunRequest) (*apiv1.FailRunResponse, error) {
	id, err := parseUUID(runID)
	if err != nil {
		return nil, fmt.Errorf("invalid run_id: %w", ErrBadRequest)
	}

	run, err := s.store.GetRun(ctx, id)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return nil, fmt.Errorf("run %q: %w", runID, db.ErrNotFound)
		}
		return nil, err
	}

	task, err := s.store.GetTask(ctx, run.TaskID)
	if err != nil {
		return nil, err
	}

	resp := &apiv1.FailRunResponse{
		RunID:   runID,
		Status:  apiv1.RunStatusFailed,
		Attempt: run.Attempt,
	}

	err = s.store.ExecTx(ctx, func(q dbgen.Querier) error {
		if txErr := q.FailRun(ctx, dbgen.FailRunParams{
			ID:    id,
			Error: pgtype.Text{String: req.Error, Valid: true},
		}); txErr != nil {
			return txErr
		}

		next, at, txErr := retryOrFailTask(ctx, q, task, run.Attempt)
		if txErr != nil {
			return txErr
		}
		if next != nil {
			nextID := uuidString(next.ID)
			resp.NextRunID = &nextID
			resp.NextAttemptAt = &at
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	return resp, nil
}

func (s *Service) ScheduleRun(ctx context.Context, runID string, req apiv1.ScheduleRunRequest) (*apiv1.ScheduleRunResponse, error) {
	id, err := parseUUID(runID)
	if err != nil {
		return nil, fmt.Errorf("invalid run_id: %w", ErrBadRequest)
	}

	if err := s.store.ScheduleRun(ctx, dbgen.ScheduleRunParams{
		ID:          id,
		ScheduledAt: pgtype.Timestamptz{Time: req.RunAt, Valid: true},
	}); err != nil {
		return nil, err
	}

	return &apiv1.ScheduleRunResponse{
		RunID:       runID,
		ScheduledAt: req.RunAt,
	}, nil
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
		if err != nil {
			return err
		}
		if task.Status != dbgen.TaskStatusPending {
			continue
		}
		if _, _, err := retryOrFailTask(ctx, q, task, e.Attempt); err != nil {
			return err
		}
	}
	return nil
}

// retryOrFailTask schedules the next attempt after a run of task failed at the
// given attempt and returns it, or fails the task and returns nil if it has no
// attempts left.
func retryOrFailTask(ctx context.Context, q dbgen.Querier, task dbgen.Task, attempt int32) (*dbgen.Run, time.Time, error) {
	if attempt >= task.MaxAttempts {
		return nil, time.Time{}, q.UpdateTaskStatus(ctx, dbgen.UpdateTaskStatusParams{
			ID:          task.ID,
			Status:      dbgen.TaskStatusFailed,
			CompletedAt: pgtype.Timestamptz{Time: time.Now(), Valid: true},
		})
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

func retryDelay(retryStrategyJSON []byte, attempt int32) time.Duration {
	if len(retryStrategyJSON) == 0 {
		return defaultRetryDelay
	}

	var rs apiv1.RetryStrategy
	if err := json.Unmarshal(retryStrategyJSON, &rs); err != nil {
		return defaultRetryDelay
	}

	switch rs.Kind {
	case apiv1.RetryFixed:
		return time.Duration(rs.BaseSeconds * float64(time.Second))
	case apiv1.RetryExponential:
		factor := defaultExponentialFactor
		if rs.Factor != nil {
			factor = *rs.Factor
		}
		delay := rs.BaseSeconds * math.Pow(factor, float64(attempt-1))
		if rs.MaxSeconds != nil && delay > *rs.MaxSeconds {
			delay = *rs.MaxSeconds
		}
		return time.Duration(delay * float64(time.Second))
	default:
		return time.Duration(rs.BaseSeconds * float64(time.Second))
	}
}
