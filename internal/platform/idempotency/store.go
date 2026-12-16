// Package idempotency implements Idempotency-Key request protection backed by PostgreSQL.
//
// A route wrapped by Middleware must carry an Idempotency-Key (UUID). The first request claims the
// key (IN_PROGRESS), runs the handler once and stores the exact response (COMPLETED). Retries with
// the same key and payload replay that response; concurrent duplicates get 409; the same key with a
// different payload gets 422. See docs/design/idempotency.md.
package idempotency

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	idempotencydb "github.com/rizzsv/warticket-flashsale/internal/platform/idempotency/db"
)

const (
	statusInProgress = "IN_PROGRESS"

	// maxBeginAttempts bounds the claim/reclaim/read loop when rows appear or vanish between statements.
	maxBeginAttempts = 3
)

// ErrContention indicates the key kept changing state while being claimed.
var ErrContention = errors.New("idempotency key contention")

// ErrLockLost indicates the caller no longer owns the key (it was reclaimed or released).
var ErrLockLost = errors.New("idempotency key ownership lost")

// Outcome is the result of attempting to begin processing a keyed request.
type Outcome int

const (
	// OutcomeAcquired means the caller owns the key and must run the handler.
	OutcomeAcquired Outcome = iota
	// OutcomeReplay means a COMPLETED response exists for the same payload.
	OutcomeReplay
	// OutcomeInProgress means another request with the same key and payload is still running.
	OutcomeInProgress
	// OutcomeMismatch means the key was already used with a different payload.
	OutcomeMismatch
)

// Response is a captured HTTP response stored for replay.
type Response struct {
	StatusCode int
	Headers    http.Header
	Body       []byte
}

// Claim is the outcome of Store.Begin.
type Claim struct {
	Outcome  Outcome
	Token    uuid.UUID // ownership token, set when Outcome == OutcomeAcquired
	Response Response  // stored response, set when Outcome == OutcomeReplay
}

// Store persists idempotency state.
type Store interface {
	Begin(ctx context.Context, userID uuid.UUID, key, requestHash string) (Claim, error)
	Complete(ctx context.Context, userID uuid.UUID, key string, token uuid.UUID, resp Response) error
	Release(ctx context.Context, userID uuid.UUID, key string, token uuid.UUID) error
}

// PostgresStore implements Store with sqlc queries. All state transitions are single atomic statements,
// so correctness relies on the (user_id, key) primary key rather than on process-local state.
type PostgresStore struct {
	q           *idempotencydb.Queries
	ttl         time.Duration
	lockTimeout time.Duration
}

// NewPostgresStore builds a store. ttl bounds how long a key (and its replay) is valid; lockTimeout is how
// long an IN_PROGRESS key may be held before another request with the same payload may take it over.
func NewPostgresStore(db idempotencydb.DBTX, ttl, lockTimeout time.Duration) (*PostgresStore, error) {
	if ttl <= 0 {
		return nil, errors.New("idempotency ttl must be positive")
	}
	if lockTimeout <= 0 {
		return nil, errors.New("idempotency lock timeout must be positive")
	}
	return &PostgresStore{q: idempotencydb.New(db), ttl: ttl, lockTimeout: lockTimeout}, nil
}

// Begin claims the key, takes over an expired/stale one, or reports what already exists.
func (s *PostgresStore) Begin(ctx context.Context, userID uuid.UUID, key, requestHash string) (Claim, error) {
	token := uuid.New()

	for range maxBeginAttempts {
		inserted, err := s.q.ClaimKey(ctx, idempotencydb.ClaimKeyParams{
			UserID: userID, Key: key, RequestHash: requestHash, LockToken: token,
		})
		if err != nil {
			return Claim{}, fmt.Errorf("claim idempotency key: %w", err)
		}
		if inserted == 1 {
			return Claim{Outcome: OutcomeAcquired, Token: token}, nil
		}

		reclaimed, err := s.q.ReclaimKey(ctx, idempotencydb.ReclaimKeyParams{
			UserID: userID, Key: key, RequestHash: requestHash, LockToken: token,
			TtlSeconds: s.ttl.Seconds(), LockTimeoutSeconds: s.lockTimeout.Seconds(),
		})
		if err != nil {
			return Claim{}, fmt.Errorf("reclaim idempotency key: %w", err)
		}
		if reclaimed == 1 {
			return Claim{Outcome: OutcomeAcquired, Token: token}, nil
		}

		row, err := s.q.GetKey(ctx, idempotencydb.GetKeyParams{UserID: userID, Key: key})
		if errors.Is(err, pgx.ErrNoRows) {
			continue // released between statements; try to claim again
		}
		if err != nil {
			return Claim{}, fmt.Errorf("read idempotency key: %w", err)
		}

		if row.RequestHash != requestHash {
			return Claim{Outcome: OutcomeMismatch}, nil
		}
		if row.Status == statusInProgress {
			return Claim{Outcome: OutcomeInProgress}, nil
		}
		resp, err := responseFromRow(row)
		if err != nil {
			return Claim{}, err
		}
		return Claim{Outcome: OutcomeReplay, Response: resp}, nil
	}
	return Claim{}, ErrContention
}

// Complete stores the response and marks the key COMPLETED, only if the caller still owns it.
func (s *PostgresStore) Complete(ctx context.Context, userID uuid.UUID, key string, token uuid.UUID, resp Response) error {
	code32, err := validHTTPStatusInt32(resp.StatusCode)
	if err != nil {
		return err
	}
	hdrMap := resp.Headers
	if hdrMap == nil {
		hdrMap = http.Header{}
	}
	headers, err := json.Marshal(hdrMap)
	if err != nil {
		return fmt.Errorf("encode idempotency headers: %w", err)
	}
	affected, err := s.q.CompleteKey(ctx, idempotencydb.CompleteKeyParams{
		ResponseCode:    pgtype.Int4{Int32: code32, Valid: true},
		ResponseHeaders: headers,
		ResponseBody:    nonNilBytes(resp.Body),
		UserID:          userID,
		Key:             key,
		LockToken:       token,
	})
	if err != nil {
		return fmt.Errorf("complete idempotency key: %w", err)
	}
	if affected != 1 {
		return ErrLockLost
	}
	return nil
}

// Release deletes an IN_PROGRESS key owned by the caller so the client may retry.
func (s *PostgresStore) Release(ctx context.Context, userID uuid.UUID, key string, token uuid.UUID) error {
	if _, err := s.q.ReleaseKey(ctx, idempotencydb.ReleaseKeyParams{UserID: userID, Key: key, LockToken: token}); err != nil {
		return fmt.Errorf("release idempotency key: %w", err)
	}
	return nil
}

// DeleteExpired removes keys older than the TTL and returns how many were deleted.
func (s *PostgresStore) DeleteExpired(ctx context.Context) (int64, error) {
	n, err := s.q.DeleteExpiredKeys(ctx, s.ttl.Seconds())
	if err != nil {
		return 0, fmt.Errorf("delete expired idempotency keys: %w", err)
	}
	return n, nil
}

func validHTTPStatusInt32(status int) (int32, error) {
	if status < 100 || status > 599 {
		return 0, fmt.Errorf("invalid response status %d", status)
	}
	return int32(status), nil
}

func responseFromRow(row idempotencydb.GetKeyRow) (Response, error) {
	if !row.ResponseCode.Valid {
		return Response{}, errors.New("completed idempotency key has no response code")
	}
	headers := make(http.Header)
	if len(row.ResponseHeaders) > 0 {
		// Support both multi-value map[string][]string and legacy map[string]string encodings.
		if err := json.Unmarshal(row.ResponseHeaders, &headers); err != nil {
			var flat map[string]string
			if flatErr := json.Unmarshal(row.ResponseHeaders, &flat); flatErr != nil {
				return Response{}, fmt.Errorf("decode idempotency headers: %w", err)
			}
			headers = make(http.Header, len(flat))
			for k, v := range flat {
				headers.Set(k, v)
			}
		}
	}
	return Response{StatusCode: int(row.ResponseCode.Int32), Headers: headers, Body: row.ResponseBody}, nil
}

func nonNilBytes(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}
