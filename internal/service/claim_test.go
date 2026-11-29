package service

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apiv1 "github.com/cornelmarck/durable-execution/api/v1"
	dbgen "github.com/cornelmarck/durable-execution/internal/db/gen"
)

var claimQueueID = pgtype.UUID{Bytes: [16]byte{1}, Valid: true}

// newClaimMock returns a store for ClaimTasks tests: claims go through claim,
// there are no expired claims, and tasks have no headers or retry strategy.
// Tests override the other funcs as needed.
func newClaimMock(claim func(context.Context, dbgen.ClaimRunsParams) ([]dbgen.ClaimRunsRow, error)) *StoreMock {
	m := &StoreMock{
		GetQueueByNameFunc: func(ctx context.Context, name string) (dbgen.Queue, error) {
			return dbgen.Queue{ID: claimQueueID}, nil
		},
		ExpireClaimsFunc: func(ctx context.Context, queueID pgtype.UUID) ([]dbgen.ExpireClaimsRow, error) {
			return nil, nil
		},
		ClaimRunsFunc: claim,
		GetTaskOptionsFunc: func(ctx context.Context, ids []pgtype.UUID) ([]dbgen.GetTaskOptionsRow, error) {
			rows := make([]dbgen.GetTaskOptionsRow, 0, len(ids))
			for _, id := range ids {
				rows = append(rows, dbgen.GetTaskOptionsRow{ID: id})
			}
			return rows, nil
		},
	}
	m.ExecTxFunc = func(ctx context.Context, fn func(dbgen.Querier) error) error {
		return fn(m)
	}
	return m
}

func noRuns(context.Context, dbgen.ClaimRunsParams) ([]dbgen.ClaimRunsRow, error) {
	return nil, nil
}

func claim(t *testing.T, svc *Service) []apiv1.ClaimedTask {
	t.Helper()
	resp, err := svc.ClaimTasks(context.Background(), "q", apiv1.ClaimTasksRequest{Limit: 10, ClaimTimeout: 30})
	require.NoError(t, err)
	return resp.Tasks
}

func uid(b byte) pgtype.UUID { return pgtype.UUID{Bytes: [16]byte{b}, Valid: true} }

func TestClaimTasks_ExpiredClaimSchedulesRetry(t *testing.T) {
	mock := newClaimMock(noRuns)
	mock.ExpireClaimsFunc = func(ctx context.Context, queueID pgtype.UUID) ([]dbgen.ExpireClaimsRow, error) {
		assert.Equal(t, claimQueueID, queueID)
		return []dbgen.ExpireClaimsRow{{ID: uid(2), TaskID: uid(3), Attempt: 1}}, nil
	}
	mock.GetTaskFunc = func(ctx context.Context, id pgtype.UUID) (dbgen.Task, error) {
		return dbgen.Task{ID: id, MaxAttempts: 3, Status: dbgen.TaskStatusPending}, nil
	}
	mock.CreateRunFunc = func(ctx context.Context, arg dbgen.CreateRunParams) (dbgen.Run, error) {
		assert.Equal(t, uid(3), arg.TaskID)
		assert.Equal(t, int32(2), arg.Attempt)
		assert.True(t, arg.ScheduledAt.Valid, "retry is scheduled with the task's delay")
		return dbgen.Run{ID: uid(4)}, nil
	}

	assert.Empty(t, claim(t, New(mock)))
	assert.Len(t, mock.CreateRunCalls(), 1)
	assert.Empty(t, mock.UpdateTaskStatusCalls())
}

func TestClaimTasks_ExpiredClaimOnLastAttemptFailsTask(t *testing.T) {
	mock := newClaimMock(noRuns)
	mock.ExpireClaimsFunc = func(ctx context.Context, queueID pgtype.UUID) ([]dbgen.ExpireClaimsRow, error) {
		return []dbgen.ExpireClaimsRow{{ID: uid(2), TaskID: uid(3), Attempt: 3}}, nil
	}
	mock.GetTaskFunc = func(ctx context.Context, id pgtype.UUID) (dbgen.Task, error) {
		return dbgen.Task{ID: id, MaxAttempts: 3, Status: dbgen.TaskStatusPending}, nil
	}
	mock.UpdateTaskStatusFunc = func(ctx context.Context, arg dbgen.UpdateTaskStatusParams) error {
		assert.Equal(t, uid(3), arg.ID)
		assert.Equal(t, dbgen.TaskStatusFailed, arg.Status)
		return nil
	}

	assert.Empty(t, claim(t, New(mock)))
	assert.Len(t, mock.UpdateTaskStatusCalls(), 1)
	assert.Empty(t, mock.CreateRunCalls())
}

func TestClaimTasks_ExpiredClaimOfFinishedTaskIsNotRetried(t *testing.T) {
	mock := newClaimMock(noRuns)
	mock.ExpireClaimsFunc = func(ctx context.Context, queueID pgtype.UUID) ([]dbgen.ExpireClaimsRow, error) {
		return []dbgen.ExpireClaimsRow{{ID: uid(2), TaskID: uid(3), Attempt: 1}}, nil
	}
	mock.GetTaskFunc = func(ctx context.Context, id pgtype.UUID) (dbgen.Task, error) {
		return dbgen.Task{ID: id, MaxAttempts: 3, Status: dbgen.TaskStatusCompleted}, nil
	}

	assert.Empty(t, claim(t, New(mock)))
	assert.Empty(t, mock.CreateRunCalls())
	assert.Empty(t, mock.UpdateTaskStatusCalls())
}

func TestClaimTasks_UnreadableTaskIsFailed(t *testing.T) {
	decodeErr := pgx.ScanArgError{ColumnIndex: 1, Err: errors.New("json: cannot unmarshal number")}
	good, bad := uid(10), uid(20)

	mock := newClaimMock(func(ctx context.Context, arg dbgen.ClaimRunsParams) ([]dbgen.ClaimRunsRow, error) {
		return []dbgen.ClaimRunsRow{
			{ID: uid(11), TaskID: good, Attempt: 1, TaskName: "good"},
			{ID: uid(21), TaskID: bad, Attempt: 1, TaskName: "bad"},
		}, nil
	})
	mock.GetTaskOptionsFunc = func(ctx context.Context, ids []pgtype.UUID) ([]dbgen.GetTaskOptionsRow, error) {
		return nil, decodeErr
	}
	mock.GetTaskFunc = func(ctx context.Context, id pgtype.UUID) (dbgen.Task, error) {
		if id == bad {
			return dbgen.Task{}, decodeErr
		}
		return dbgen.Task{ID: id}, nil
	}
	mock.FailRunFunc = func(ctx context.Context, arg dbgen.FailRunParams) error {
		assert.Equal(t, uid(21), arg.ID)
		assert.True(t, strings.HasPrefix(arg.Error.String, "task data could not be read: "), arg.Error.String)
		return nil
	}
	mock.UpdateTaskStatusFunc = func(ctx context.Context, arg dbgen.UpdateTaskStatusParams) error {
		assert.Equal(t, bad, arg.ID)
		assert.Equal(t, dbgen.TaskStatusFailed, arg.Status)
		return nil
	}

	tasks := claim(t, New(mock))
	require.Len(t, tasks, 1, "the readable run is still handed out")
	assert.Equal(t, "good", tasks[0].TaskName)
	assert.Len(t, mock.FailRunCalls(), 1)
	assert.Len(t, mock.UpdateTaskStatusCalls(), 1)
	assert.Len(t, mock.GetTaskCalls(), 2, "falls back to one read per task")
}

func TestClaimTasks_StoreErrorFailsTheClaim(t *testing.T) {
	// A non-decode error must abort the transaction, not fail tasks.
	mock := newClaimMock(func(ctx context.Context, arg dbgen.ClaimRunsParams) ([]dbgen.ClaimRunsRow, error) {
		return []dbgen.ClaimRunsRow{{ID: uid(11), TaskID: uid(10)}}, nil
	})
	connErr := errors.New("connection reset")
	mock.GetTaskOptionsFunc = func(ctx context.Context, ids []pgtype.UUID) ([]dbgen.GetTaskOptionsRow, error) {
		return nil, connErr
	}

	_, err := New(mock).ClaimTasks(context.Background(), "q", apiv1.ClaimTasksRequest{Limit: 10, ClaimTimeout: 30})
	assert.ErrorIs(t, err, connErr)
	assert.Empty(t, mock.FailRunCalls())
	assert.Empty(t, mock.UpdateTaskStatusCalls())
}
