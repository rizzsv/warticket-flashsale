package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	pgCodeUniqueViolation     = "23505"
	pgCodeCheckViolation      = "23514"
	pgCodeForeignKeyViolation = "23503"
	pgCodeSerializationFail   = "40001"
	pgCodeDeadlockDetected    = "40P01"
)

// Beginner abstracts transaction creation so *pgxpool.Pool and test fakes share the same contract.
type Beginner interface {
	BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error)
}

// WithTx executes fn inside a PostgreSQL transaction, rolling back automatically on error or panic.
func WithTx(ctx context.Context, pool Beginner, fn func(pgx.Tx) error) (err error) {
	return WithTxOptions(ctx, pool, pgx.TxOptions{}, fn)
}

// WithTxOptions executes fn inside a transaction with explicit pgx.TxOptions.
func WithTxOptions(ctx context.Context, pool Beginner, opts pgx.TxOptions, fn func(pgx.Tx) error) (err error) {
	if pool == nil {
		return errors.New("postgres beginner is nil")
	}

	tx, err := pool.BeginTx(ctx, opts)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}

	committed := false
	defer func() {
		if committed {
			return
		}
		// Use WithoutCancel so rollback still runs even if ctx was canceled mid-transaction.
		rbCtx := context.WithoutCancel(ctx)
		if rbErr := tx.Rollback(rbCtx); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			if err != nil {
				err = errors.Join(err, fmt.Errorf("rollback tx: %w", rbErr))
			} else {
				err = fmt.Errorf("rollback tx: %w", rbErr)
			}
		}
	}()

	if fnErr := fn(tx); fnErr != nil {
		return fnErr
	}

	if commitErr := tx.Commit(ctx); commitErr != nil {
		return fmt.Errorf("commit tx: %w", commitErr)
	}
	committed = true
	return nil
}

// IsUniqueViolation reports whether err is a PostgreSQL unique constraint violation (23505).
func IsUniqueViolation(err error) bool {
	return hasPGCode(err, pgCodeUniqueViolation)
}

// IsCheckViolation reports whether err is a PostgreSQL CHECK constraint violation (23514).
func IsCheckViolation(err error) bool {
	return hasPGCode(err, pgCodeCheckViolation)
}

// IsForeignKeyViolation reports whether err is a PostgreSQL foreign key violation (23503).
func IsForeignKeyViolation(err error) bool {
	return hasPGCode(err, pgCodeForeignKeyViolation)
}

// IsRetryableTxError reports whether err is a serialization failure (40001) or deadlock (40P01).
func IsRetryableTxError(err error) bool {
	return hasPGCode(err, pgCodeSerializationFail) || hasPGCode(err, pgCodeDeadlockDetected)
}

func hasPGCode(err error, code string) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == code
	}
	return false
}
