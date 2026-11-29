package db

import (
	"context"
	"errors"
	"fmt"

	dbgen "github.com/cornelmarck/durable-execution/internal/db/gen"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	// ErrNotFound is returned by Store methods when a queried row does not exist.
	ErrNotFound = errors.New("not found")

	// ErrConflict is returned when a write violates a unique constraint.
	ErrConflict = errors.New("conflict")

	// ErrUndecodable is returned when a row was read but a column could not
	// be decoded into its Go type, such as a typed JSONB column holding JSON
	// of the wrong shape. The row's data is bad; the query itself succeeded.
	ErrUndecodable = errors.New("stored data could not be decoded")
)

// Store wraps the sqlc-generated Queries with a connection pool and
// transaction support. All query methods are available directly via embedding.
type Store struct {
	pool *pgxpool.Pool
	queries
}

// queries wraps the generated queries so that their errors are translated
// into this package's errors. Both Store and the transactions run by ExecTx
// use it, so callers see the same errors inside and outside a transaction.
type queries struct {
	*dbgen.Queries
}

// NewStore creates a Store backed by the given connection pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{
		pool:    pool,
		queries: queries{dbgen.New(pool)},
	}
}

// ExecTx runs fn within a database transaction. The Querier passed to fn is
// bound to the transaction. If fn returns an error the transaction is rolled
// back; otherwise it is committed.
func (s *Store) ExecTx(ctx context.Context, fn func(dbgen.Querier) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	if err := fn(queries{s.Queries.WithTx(tx)}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (q queries) GetRun(ctx context.Context, id pgtype.UUID) (dbgen.Run, error) {
	r, err := q.Queries.GetRun(ctx, id)
	return r, translate(err)
}

func (q queries) GetTask(ctx context.Context, id pgtype.UUID) (dbgen.Task, error) {
	r, err := q.Queries.GetTask(ctx, id)
	return r, translate(err)
}

func (q queries) GetTaskOptions(ctx context.Context, ids []pgtype.UUID) ([]dbgen.GetTaskOptionsRow, error) {
	r, err := q.Queries.GetTaskOptions(ctx, ids)
	return r, translate(err)
}

func (q queries) GetQueueByName(ctx context.Context, name string) (dbgen.Queue, error) {
	r, err := q.Queries.GetQueueByName(ctx, name)
	return r, translate(err)
}

func (q queries) GetEventByName(ctx context.Context, eventName string) (dbgen.Event, error) {
	r, err := q.Queries.GetEventByName(ctx, eventName)
	return r, translate(err)
}

func (q queries) GetCheckpoint(ctx context.Context, arg dbgen.GetCheckpointParams) (dbgen.Checkpoint, error) {
	r, err := q.Queries.GetCheckpoint(ctx, arg)
	return r, translate(err)
}

func (q queries) CreateWorkflowRun(ctx context.Context, arg dbgen.CreateWorkflowRunParams) (dbgen.WorkflowRun, error) {
	r, err := q.Queries.CreateWorkflowRun(ctx, arg)
	return r, translate(err)
}

func (q queries) GetWorkflowRun(ctx context.Context, id pgtype.UUID) (dbgen.WorkflowRun, error) {
	r, err := q.Queries.GetWorkflowRun(ctx, id)
	return r, translate(err)
}

func (q queries) UpdateWorkflowRun(ctx context.Context, arg dbgen.UpdateWorkflowRunParams) (dbgen.WorkflowRun, error) {
	r, err := q.Queries.UpdateWorkflowRun(ctx, arg)
	return r, translate(err)
}

func (q queries) CreateQueue(ctx context.Context, arg dbgen.CreateQueueParams) (dbgen.Queue, error) {
	r, err := q.Queries.CreateQueue(ctx, arg)
	if isUniqueViolation(err) {
		return dbgen.Queue{}, ErrConflict
	}
	return r, err
}

// translate maps driver errors from reads to ErrNotFound and ErrUndecodable.
// A decode error keeps the driver's message, which names the column.
func translate(err error) error {
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return ErrNotFound
	case isDecodeError(err):
		return fmt.Errorf("%w: %w", ErrUndecodable, err)
	default:
		return err
	}
}

func isDecodeError(err error) bool {
	_, ok := errors.AsType[pgx.ScanArgError](err)
	return ok
}

func isUniqueViolation(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pgErr.Code == "23505"
}
