package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	apiv1 "github.com/cornelmarck/durable-execution/api/v1"
	db "github.com/cornelmarck/durable-execution/internal/db"
	"github.com/cornelmarck/durable-execution/internal/db/dbtypes"
	dbgen "github.com/cornelmarck/durable-execution/internal/db/gen"
)

const (
	defaultMaxAttempts = int32(1)
	defaultListLimit   = int32(50)
)

func (s *Service) CreateTask(ctx context.Context, queueName string, req apiv1.CreateTaskRequest) (*apiv1.CreateTaskResponse, error) {
	queue, err := s.store.GetQueueByName(ctx, queueName)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return nil, fmt.Errorf("queue %q: %w", queueName, db.ErrNotFound)
		}
		return nil, err
	}

	var params []byte
	if req.Params != nil {
		params, _ = json.Marshal(req.Params)
	}

	maxAttempts := defaultMaxAttempts
	if req.MaxAttempts != nil {
		maxAttempts = *req.MaxAttempts
	}
	startTimeout := int32(0)
	if req.StartTimeout != nil {
		startTimeout = *req.StartTimeout
	}
	executionTimeout := int32(0)
	if req.ExecutionTimeout != nil {
		executionTimeout = *req.ExecutionTimeout
	}

	var workflowRunID pgtype.UUID
	if req.WorkflowRunID != nil {
		wid, err := parseUUID(*req.WorkflowRunID)
		if err != nil {
			return nil, fmt.Errorf("invalid workflow_run_id: %w", ErrBadRequest)
		}
		workflowRunID = wid
	}

	var taskID pgtype.UUID
	var runID pgtype.UUID

	err = s.store.ExecTx(ctx, func(q dbgen.Querier) error {
		var txErr error
		taskID, txErr = q.CreateTask(ctx, dbgen.CreateTaskParams{
			QueueID:          queue.ID,
			TaskName:         req.TaskName,
			Params:           params,
			Headers:          dbtypes.StringMap(req.Headers),
			RetryStrategy:    retryStrategyToDB(req.RetryStrategy),
			MaxAttempts:      maxAttempts,
			StartTimeout:     startTimeout,
			ExecutionTimeout: executionTimeout,
			WorkflowRunID:    workflowRunID,
		})
		if txErr != nil {
			return txErr
		}

		run, txErr := q.CreateRun(ctx, dbgen.CreateRunParams{
			TaskID:  taskID,
			Attempt: 1,
		})
		if txErr != nil {
			return txErr
		}
		runID = run.ID
		return nil
	})
	if err != nil {
		return nil, err
	}

	resp := &apiv1.CreateTaskResponse{
		TaskID: uuidString(taskID),
		RunID:  uuidString(runID),
	}
	if req.WorkflowRunID != nil {
		resp.WorkflowRunID = req.WorkflowRunID
	}
	return resp, nil
}

func (s *Service) ClaimTasks(ctx context.Context, queueName string, req apiv1.ClaimTasksRequest) (*apiv1.ClaimTasksResponse, error) {
	queue, err := s.store.GetQueueByName(ctx, queueName)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return nil, fmt.Errorf("queue %q: %w", queueName, db.ErrNotFound)
		}
		return nil, err
	}

	tasks, err := s.claimRuns(ctx, queue.ID, req.Limit, req.ClaimTimeout)
	if err != nil {
		return nil, err
	}

	// Long-poll: wait for runs if none are immediately available.
	if len(tasks) == 0 && s.notifier != nil && req.LongPollSeconds != nil && *req.LongPollSeconds > 0 {
		deadline := time.After(time.Duration(*req.LongPollSeconds) * time.Second)
	wait:
		for len(tasks) == 0 {
			// Obtain the signal channel before claiming so we don't miss
			// notifications that arrive between the claim and the wait.
			sig := s.notifier.Signal(queueName)

			tasks, err = s.claimRuns(ctx, queue.ID, req.Limit, req.ClaimTimeout)
			if err != nil {
				return nil, err
			}
			if len(tasks) > 0 {
				break
			}

			select {
			case <-sig:
			case <-deadline:
				break wait
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}

	return &apiv1.ClaimTasksResponse{Tasks: tasks}, nil
}

// retryStrategyToDB converts an API retry strategy to its stored form. The
// fields are the same; only the package differs.
func retryStrategyToDB(rs *apiv1.RetryStrategy) *dbtypes.RetryStrategy {
	if rs == nil {
		return nil
	}
	return &dbtypes.RetryStrategy{
		Kind:        string(rs.Kind),
		BaseSeconds: rs.BaseSeconds,
		Factor:      rs.Factor,
		MaxSeconds:  rs.MaxSeconds,
	}
}

func retryStrategyFromDB(rs *dbtypes.RetryStrategy) *apiv1.RetryStrategy {
	if rs == nil {
		return nil
	}
	return &apiv1.RetryStrategy{
		Kind:        apiv1.RetryStrategyKind(rs.Kind),
		BaseSeconds: rs.BaseSeconds,
		Factor:      rs.Factor,
		MaxSeconds:  rs.MaxSeconds,
	}
}

func (s *Service) ListTasks(ctx context.Context, queueName, status, taskName, cursor *string, limit int32) (*apiv1.ListTasksResponse, error) {
	if limit < 0 {
		return nil, fmt.Errorf("limit must be non-negative: %w", ErrBadRequest)
	}
	if limit == 0 {
		return &apiv1.ListTasksResponse{Tasks: []apiv1.TaskSummary{}}, nil
	}

	var statusFilter dbgen.NullTaskStatus
	if status != nil {
		statusFilter = dbgen.NullTaskStatus{TaskStatus: dbgen.TaskStatus(*status), Valid: true}
	}

	params := dbgen.ListTasksParams{
		QueueName: toText(queueName),
		Status:    statusFilter,
		TaskName:  toText(taskName),
		Lim:       limit + 1, // fetch one extra to detect next page
	}

	if cursor != nil {
		cursorID, err := parseUUID(*cursor)
		if err != nil {
			return nil, fmt.Errorf("invalid cursor: %w", ErrBadRequest)
		}
		params.CursorID = cursorID
	}

	rows, err := s.store.ListTasks(ctx, params)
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

	tasks := make([]apiv1.TaskSummary, 0, len(rows))
	for _, r := range rows {
		t := apiv1.TaskSummary{
			ID:          uuidString(r.ID),
			TaskName:    r.TaskName,
			Status:      apiv1.TaskStatus(r.Status),
			QueueName:   r.QueueName,
			MaxAttempts: r.MaxAttempts,
			CreatedAt:   r.CreatedAt.Time.Format(time.RFC3339),
		}
		if r.CompletedAt.Valid {
			s := r.CompletedAt.Time.Format(time.RFC3339)
			t.CompletedAt = &s
		}
		tasks = append(tasks, t)
	}

	return &apiv1.ListTasksResponse{Tasks: tasks, NextCursor: nextCursor}, nil
}
