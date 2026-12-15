package auth

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	authdb "github.com/rizzsv/warticket-flashsale/internal/auth/db"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
)

var (
	// ErrUserNotFound indicates no user matched the lookup key.
	ErrUserNotFound = errors.New("user not found")
	// ErrEmailTaken indicates a user with the email already exists.
	ErrEmailTaken = errors.New("email already registered")
)

// User represents a persisted user account.
type User struct {
	ID           uuid.UUID
	Email        string
	PasswordHash string
	Role         string
	CreatedAt    time.Time
}

// CreateUserInput holds fields required to insert a new user.
type CreateUserInput struct {
	ID           uuid.UUID
	Email        string
	PasswordHash string
	Role         string
}

// UserRepository defines user persistence operations.
type UserRepository interface {
	CreateUser(ctx context.Context, in CreateUserInput) (User, error)
	GetUserByEmail(ctx context.Context, email string) (User, error)
	GetUserByID(ctx context.Context, id uuid.UUID) (User, error)
	WithTx(tx pgx.Tx) UserRepository
}

// PostgresUserRepository implements UserRepository backed by sqlc queries.
type PostgresUserRepository struct {
	q *authdb.Queries
}

// NewPostgresUserRepository constructs a PostgresUserRepository using DBTX.
func NewPostgresUserRepository(db authdb.DBTX) *PostgresUserRepository {
	return &PostgresUserRepository{q: authdb.New(db)}
}

// WithTx returns a UserRepository bound to tx.
func (r *PostgresUserRepository) WithTx(tx pgx.Tx) UserRepository {
	return &PostgresUserRepository{q: r.q.WithTx(tx)}
}

// CreateUser inserts a new user row, mapping unique violations to ErrEmailTaken.
func (r *PostgresUserRepository) CreateUser(ctx context.Context, in CreateUserInput) (User, error) {
	row, err := r.q.CreateUser(ctx, authdb.CreateUserParams{
		ID:           in.ID,
		Email:        in.Email,
		PasswordHash: in.PasswordHash,
		Role:         in.Role,
	})
	if err != nil {
		if postgres.IsUniqueViolation(err) {
			return User{}, ErrEmailTaken
		}
		return User{}, fmt.Errorf("create user: %w", err)
	}
	return mapUser(row), nil
}

// GetUserByEmail fetches a user by normalized email address.
func (r *PostgresUserRepository) GetUserByEmail(ctx context.Context, email string) (User, error) {
	row, err := r.q.GetUserByEmail(ctx, email)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return User{}, ErrUserNotFound
		}
		return User{}, fmt.Errorf("get user by email: %w", err)
	}
	return mapUser(row), nil
}

// GetUserByID fetches a user by UUID.
func (r *PostgresUserRepository) GetUserByID(ctx context.Context, id uuid.UUID) (User, error) {
	row, err := r.q.GetUserByID(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return User{}, ErrUserNotFound
		}
		return User{}, fmt.Errorf("get user by id: %w", err)
	}
	return mapUser(row), nil
}

func mapUser(row authdb.User) User {
	return User{
		ID:           row.ID,
		Email:        row.Email,
		PasswordHash: row.PasswordHash,
		Role:         row.Role,
		CreatedAt:    row.CreatedAt,
	}
}
