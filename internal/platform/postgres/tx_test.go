package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type fakeTx struct {
	pgx.Tx
	committed   bool
	rolledBack  bool
	commitErr   error
	rollbackErr error
}

func (f *fakeTx) Commit(context.Context) error {
	if f.commitErr != nil {
		return f.commitErr
	}
	f.committed = true
	return nil
}

func (f *fakeTx) Rollback(context.Context) error {
	f.rolledBack = true
	return f.rollbackErr
}

type fakeBeginner struct {
	tx  *fakeTx
	err error
}

func (b *fakeBeginner) BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error) {
	if b.err != nil {
		return nil, b.err
	}
	return b.tx, nil
}

func TestWithTx(t *testing.T) {
	t.Run("commits when fn succeeds", func(t *testing.T) {
		tx := &fakeTx{}
		err := WithTx(context.Background(), &fakeBeginner{tx: tx}, func(pgx.Tx) error {
			return nil
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !tx.committed || tx.rolledBack {
			t.Fatalf("expected committed=true rolledBack=false, got committed=%v rolledBack=%v", tx.committed, tx.rolledBack)
		}
	})

	t.Run("rolls back when fn returns error", func(t *testing.T) {
		tx := &fakeTx{}
		wantErr := errors.New("domain failure")
		err := WithTx(context.Background(), &fakeBeginner{tx: tx}, func(pgx.Tx) error {
			return wantErr
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("expected %v, got %v", wantErr, err)
		}
		if tx.committed || !tx.rolledBack {
			t.Fatalf("expected committed=false rolledBack=true, got committed=%v rolledBack=%v", tx.committed, tx.rolledBack)
		}
	})

	t.Run("rolls back and re-panics when fn panics", func(t *testing.T) {
		tx := &fakeTx{}
		var recovered any
		func() {
			defer func() {
				recovered = recover()
			}()
			if err := WithTx(context.Background(), &fakeBeginner{tx: tx}, func(pgx.Tx) error {
				panic("unexpected boom")
			}); err != nil {
				t.Errorf("unexpected error return before panic: %v", err)
			}
		}()

		if recovered != "unexpected boom" {
			t.Fatalf("expected panic to propagate, got %v", recovered)
		}
		if tx.committed || !tx.rolledBack {
			t.Fatalf("expected rollback on panic, got committed=%v rolledBack=%v", tx.committed, tx.rolledBack)
		}
	})

	t.Run("returns error on begin failure", func(t *testing.T) {
		wantErr := errors.New("pool exhausted")
		err := WithTx(context.Background(), &fakeBeginner{err: wantErr}, func(pgx.Tx) error {
			return nil
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("expected %v, got %v", wantErr, err)
		}
	})
}

func TestPGErrorHelpers(t *testing.T) {
	if !IsUniqueViolation(&pgconn.PgError{Code: "23505"}) {
		t.Error("expected unique violation match")
	}
	if !IsCheckViolation(&pgconn.PgError{Code: "23514"}) {
		t.Error("expected check violation match")
	}
	if !IsForeignKeyViolation(&pgconn.PgError{Code: "23503"}) {
		t.Error("expected foreign key violation match")
	}
	if !IsRetryableTxError(&pgconn.PgError{Code: "40001"}) || !IsRetryableTxError(&pgconn.PgError{Code: "40P01"}) {
		t.Error("expected retryable tx error match")
	}
}
