package auth

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"

	authdb "github.com/rizzsv/warticket-flashsale/internal/auth/db"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

func TestNewTokenManagerAndVerifyEdgeCases(t *testing.T) {
	t.Parallel()

	t.Run("constructor validation", func(t *testing.T) {
		if _, err := NewTokenManager("", "iss", time.Hour); err == nil {
			t.Fatal("expected error for empty secret")
		}
		if _, err := NewTokenManager("secret", "iss", 0); err == nil {
			t.Fatal("expected error for non-positive ttl")
		}
		tm, err := NewTokenManager("secret-value", "", time.Hour)
		if err != nil {
			t.Fatalf("expected default issuer to work, got %v", err)
		}
		if tm.issuer != "warticket-api" {
			t.Fatalf("expected default issuer warticket-api, got %q", tm.issuer)
		}
	})

	t.Run("verify rejects malformed, wrong issuer, and non-uuid subject", func(t *testing.T) {
		tm, err := NewTokenManager("test-secret-key-32-chars-minimum", "warticket-api", time.Hour)
		if err != nil {
			t.Fatalf("NewTokenManager: %v", err)
		}

		if _, err := tm.Verify("not-a-jwt"); !errors.Is(err, ErrInvalidToken) {
			t.Fatalf("expected ErrInvalidToken for malformed token, got %v", err)
		}

		wrongIss, err := NewTokenManager("test-secret-key-32-chars-minimum", "other-issuer", time.Hour)
		if err != nil {
			t.Fatalf("NewTokenManager wrongIss: %v", err)
		}
		tokWrongIss, _, err := wrongIss.Issue(uuid.New(), RoleUser)
		if err != nil {
			t.Fatalf("issue wrong issuer token: %v", err)
		}
		if _, err := tm.Verify(tokWrongIss); !errors.Is(err, ErrInvalidToken) {
			t.Fatalf("expected ErrInvalidToken for wrong issuer, got %v", err)
		}

		badSubToken := jwt.NewWithClaims(jwt.SigningMethodHS256, Claims{
			Role: RoleUser,
			RegisteredClaims: jwt.RegisteredClaims{
				Subject:   "not-a-uuid",
				Issuer:    "warticket-api",
				ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
			},
		})
		signedBadSub, err := badSubToken.SignedString(tm.secret)
		if err != nil {
			t.Fatalf("sign bad sub token: %v", err)
		}
		if _, err := tm.Verify(signedBadSub); !errors.Is(err, ErrInvalidToken) {
			t.Fatalf("expected ErrInvalidToken for non-uuid subject, got %v", err)
		}
	})
}

type failingUserRepo struct {
	*memoryUserRepo
	createErr error
	getErr    error
}

func (f *failingUserRepo) CreateUser(ctx context.Context, in CreateUserInput) (User, error) {
	if f.createErr != nil {
		return User{}, f.createErr
	}
	return f.memoryUserRepo.CreateUser(ctx, in)
}

func (f *failingUserRepo) GetUserByEmail(ctx context.Context, email string) (User, error) {
	if f.getErr != nil {
		return User{}, f.getErr
	}
	return f.memoryUserRepo.GetUserByEmail(ctx, email)
}

func TestAuthServiceConstructorsAndErrorPaths(t *testing.T) {
	t.Parallel()

	tm, err := NewTokenManager("test-secret-key-32-chars-minimum", "warticket-api", time.Hour)
	if err != nil {
		t.Fatalf("NewTokenManager: %v", err)
	}

	if _, err := NewServiceWithCost(newMemoryUserRepo(), tm, 1); err == nil {
		t.Fatal("expected error for invalid bcrypt cost")
	}

	if testing.Short() {
		t.Skip("skipping bcrypt cost 12 constructor test in short mode")
	}
	prodSvc, err := NewService(newMemoryUserRepo(), tm)
	if err != nil || prodSvc.bcryptCost != BcryptCost {
		t.Fatalf("NewService failed: svc=%v err=%v", prodSvc, err)
	}

	// Weak password and oversized password rejected.
	svc, err := NewServiceWithCost(newMemoryUserRepo(), tm, bcrypt.MinCost)
	if err != nil {
		t.Fatalf("NewServiceWithCost: %v", err)
	}
	if _, err := svc.Register(context.Background(), "a@b.com", "short"); !errors.Is(err, ErrWeakPassword) {
		t.Fatalf("expected ErrWeakPassword for short password, got %v", err)
	}
	if _, err := svc.Register(context.Background(), "a@b.com", strings.Repeat("a", 80)); !errors.Is(err, ErrWeakPassword) {
		t.Fatalf("expected ErrWeakPassword for >72 byte password, got %v", err)
	}

	// Unexpected repo errors propagate cleanly.
	failRepo := &failingUserRepo{memoryUserRepo: newMemoryUserRepo(), createErr: errors.New("db down"), getErr: errors.New("db down")}
	failSvc, err := NewServiceWithCost(failRepo, tm, bcrypt.MinCost)
	if err != nil {
		t.Fatalf("NewServiceWithCost failRepo: %v", err)
	}
	if _, err := failSvc.Register(context.Background(), "user@example.com", "ValidPass123!"); err == nil {
		t.Fatal("expected create error")
	}
	if _, err := failSvc.Login(context.Background(), "user@example.com", "ValidPass123!"); err == nil {
		t.Fatal("expected get error")
	}

	// mapUser preserves fields cleanly.
	uid := uuid.New()
	now := time.Now().UTC()
	u := mapUser(authdb.User{ID: uid, Email: "x@y.com", PasswordHash: "h", Role: RoleAdmin, CreatedAt: now})
	if u.ID != uid || u.Email != "x@y.com" || u.Role != RoleAdmin {
		t.Fatalf("unexpected mapUser result: %+v", u)
	}
}

func TestAuthHandlerErrorBranchesTableDriven(t *testing.T) {
	t.Parallel()

	tm, err := NewTokenManager("test-secret-key-32-chars-minimum", "warticket-api", time.Hour)
	if err != nil {
		t.Fatalf("NewTokenManager: %v", err)
	}
	repo := newMemoryUserRepo()
	svc, err := NewServiceWithCost(repo, tm, bcrypt.MinCost)
	if err != nil {
		t.Fatalf("NewServiceWithCost: %v", err)
	}

	r := chi.NewRouter()
	NewHandler(svc, nil).RegisterRoutes(r)

	// RequireRole without RequireAuth context must return 401.
	r.Group(func(pr chi.Router) {
		pr.Use(RequireRole(RoleAdmin, nil))
		pr.Get("/v1/admin/no-auth-ctx", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
	})

	tests := []struct {
		name       string
		method     string
		target     string
		body       string
		wantStatus int
		wantCode   string
	}{
		{name: "register invalid JSON -> 400", method: http.MethodPost, target: "/v1/auth/register", body: `{bad`, wantStatus: http.StatusBadRequest, wantCode: "INVALID_REQUEST"},
		{name: "register validation error -> 422", method: http.MethodPost, target: "/v1/auth/register", body: `{"email":"not-email","password":"123"}`, wantStatus: http.StatusUnprocessableEntity, wantCode: "VALIDATION_ERROR"},
		{name: "login invalid JSON -> 400", method: http.MethodPost, target: "/v1/auth/login", body: `{bad`, wantStatus: http.StatusBadRequest, wantCode: "INVALID_REQUEST"},
		{name: "login validation error -> 422", method: http.MethodPost, target: "/v1/auth/login", body: `{"email":"bad","password":""}`, wantStatus: http.StatusUnprocessableEntity, wantCode: "VALIDATION_ERROR"},
		{name: "require role without auth context -> 401", method: http.MethodGet, target: "/v1/admin/no-auth-ctx", wantStatus: http.StatusUnauthorized, wantCode: "UNAUTHORIZED"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.target, strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("expected %d, got %d (body: %s)", tc.wantStatus, rec.Code, rec.Body.String())
			}
			var env httpx.ErrorEnvelope
			if err := json.NewDecoder(rec.Body).Decode(&env); err != nil {
				t.Fatalf("decode error envelope: %v", err)
			}
			if env.Error.Code != tc.wantCode {
				t.Fatalf("expected code %q, got %q", tc.wantCode, env.Error.Code)
			}
		})
	}
}
