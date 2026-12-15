//go:build integration

package postgres

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestIntegrationWithTxRollbackAndCommit(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Fatal("DATABASE_URL must be set for integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := New(ctx, Config{
		URL:             dsn,
		MaxConns:        5,
		MinConns:        1,
		MaxConnLifetime: 10 * time.Minute,
		PingTimeout:     3 * time.Second,
	})
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	defer pool.Close()

	// 1. Rollback on error leaves no row in users table.
	rollbackID := uuid.New()
	rollbackEmail := "tx-rollback-" + rollbackID.String() + "@example.com"
	wantErr := errors.New("abort tx")

	err = WithTx(ctx, pool, func(tx pgx.Tx) error {
		_, execErr := tx.Exec(ctx,
			`INSERT INTO users (id, email, password_hash, role) VALUES ($1, $2, $3, 'user')`,
			rollbackID, rollbackEmail, "hash-placeholder",
		)
		if execErr != nil {
			return execErr
		}
		return wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected %v, got %v", wantErr, err)
	}

	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM users WHERE id = $1`, rollbackID).Scan(&count); err != nil {
		t.Fatalf("query rolled-back user: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected 0 rows after rollback, got %d", count)
	}

	// 2. Commit persists row; clean up afterwards.
	commitID := uuid.New()
	commitEmail := "tx-commit-" + commitID.String() + "@example.com"
	t.Cleanup(func() {
		if _, delErr := pool.Exec(context.Background(), `DELETE FROM users WHERE id = $1`, commitID); delErr != nil {
			t.Logf("cleanup committed test user: %v", delErr)
		}
	})

	err = WithTx(ctx, pool, func(tx pgx.Tx) error {
		_, execErr := tx.Exec(ctx,
			`INSERT INTO users (id, email, password_hash, role) VALUES ($1, $2, $3, 'user')`,
			commitID, commitEmail, "hash-placeholder",
		)
		return execErr
	})
	if err != nil {
		t.Fatalf("commit tx: %v", err)
	}

	if err := pool.QueryRow(ctx, `SELECT count(*) FROM users WHERE id = $1`, commitID).Scan(&count); err != nil {
		t.Fatalf("query committed user: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected 1 row after commit, got %d", count)
	}
}
