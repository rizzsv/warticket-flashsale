package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"
)

const (
	// BcryptCost is the default bcrypt work factor (cost 12 per W1-04).
	BcryptCost      = 12
	minPasswordLen  = 8
	maxPasswordByte = 72 // bcrypt silently truncates inputs longer than 72 bytes.
)

var (
	// ErrInvalidCredentials is returned for both unknown email and wrong password to avoid user enumeration.
	ErrInvalidCredentials = errors.New("invalid email or password")
	// ErrWeakPassword indicates a password failed length requirements.
	ErrWeakPassword = errors.New("password must be between 8 and 72 bytes")
)

// PublicUser is the safe user representation returned by auth endpoints (never includes password hash).
type PublicUser struct {
	ID        uuid.UUID `json:"id"`
	Email     string    `json:"email"`
	Role      string    `json:"role"`
	CreatedAt time.Time `json:"created_at"`
}

// LoginResult is returned on successful authentication.
type LoginResult struct {
	AccessToken string     `json:"access_token"`
	TokenType   string     `json:"token_type"`
	ExpiresAt   time.Time  `json:"expires_at"`
	User        PublicUser `json:"user"`
}

// Service implements user registration and JWT login use cases.
type Service struct {
	repo       UserRepository
	tokens     *TokenManager
	bcryptCost int
	dummyHash  []byte
}

// NewService constructs an auth Service using BcryptCost (12).
func NewService(repo UserRepository, tokens *TokenManager) (*Service, error) {
	return NewServiceWithCost(repo, tokens, BcryptCost)
}

// NewServiceWithCost constructs an auth Service with a custom bcrypt cost (useful for fast deterministic unit tests).
func NewServiceWithCost(repo UserRepository, tokens *TokenManager, cost int) (*Service, error) {
	if cost < bcrypt.MinCost || cost > bcrypt.MaxCost {
		return nil, fmt.Errorf("invalid bcrypt cost %d", cost)
	}
	dummy, err := bcrypt.GenerateFromPassword([]byte("dummy-constant-timing-pad"), cost)
	if err != nil {
		return nil, fmt.Errorf("generate dummy hash: %w", err)
	}
	return &Service{
		repo:       repo,
		tokens:     tokens,
		bcryptCost: cost,
		dummyHash:  dummy,
	}, nil
}

// Register creates a new user account with role "user" and a bcrypt-hashed password.
func (s *Service) Register(ctx context.Context, email, password string) (PublicUser, error) {
	normalizedEmail := strings.ToLower(strings.TrimSpace(email))
	if len(password) < minPasswordLen || len([]byte(password)) > maxPasswordByte {
		return PublicUser{}, ErrWeakPassword
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(password), s.bcryptCost)
	if err != nil {
		return PublicUser{}, fmt.Errorf("hash password: %w", err)
	}

	user, err := s.repo.CreateUser(ctx, CreateUserInput{
		ID:           uuid.New(),
		Email:        normalizedEmail,
		PasswordHash: string(hash),
		Role:         RoleUser,
	})
	if err != nil {
		return PublicUser{}, err
	}

	return toPublicUser(user), nil
}

// Login verifies user credentials in constant-ish time and issues a signed JWT access token.
func (s *Service) Login(ctx context.Context, email, password string) (LoginResult, error) {
	normalizedEmail := strings.ToLower(strings.TrimSpace(email))
	if len([]byte(password)) > maxPasswordByte {
		// Still run dummy compare to avoid revealing password-length shortcut on unknown accounts.
		runDummyCompare(s.dummyHash)
		return LoginResult{}, ErrInvalidCredentials
	}

	user, err := s.repo.GetUserByEmail(ctx, normalizedEmail)
	if err != nil {
		if errors.Is(err, ErrUserNotFound) {
			runDummyCompare(s.dummyHash)
			return LoginResult{}, ErrInvalidCredentials
		}
		return LoginResult{}, fmt.Errorf("lookup user: %w", err)
	}

	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(password)); err != nil {
		return LoginResult{}, ErrInvalidCredentials
	}

	token, exp, err := s.tokens.Issue(user.ID, user.Role)
	if err != nil {
		return LoginResult{}, err
	}

	return LoginResult{
		AccessToken: token,
		TokenType:   "Bearer",
		ExpiresAt:   exp,
		User:        toPublicUser(user),
	}, nil
}

func runDummyCompare(dummyHash []byte) {
	if err := bcrypt.CompareHashAndPassword(dummyHash, []byte("invalid-password-probe")); err != nil && !errors.Is(err, bcrypt.ErrMismatchedHashAndPassword) {
		return
	}
}

func toPublicUser(u User) PublicUser {
	return PublicUser{
		ID:        u.ID,
		Email:     u.Email,
		Role:      u.Role,
		CreatedAt: u.CreatedAt.UTC(),
	}
}
