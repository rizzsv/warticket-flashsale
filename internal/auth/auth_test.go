package auth

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"golang.org/x/crypto/bcrypt"

	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

type memoryUserRepo struct {
	byEmail map[string]User
	byID    map[uuid.UUID]User
}

func newMemoryUserRepo() *memoryUserRepo {
	return &memoryUserRepo{
		byEmail: make(map[string]User),
		byID:    make(map[uuid.UUID]User),
	}
}

func (r *memoryUserRepo) CreateUser(_ context.Context, in CreateUserInput) (User, error) {
	if _, exists := r.byEmail[in.Email]; exists {
		return User{}, ErrEmailTaken
	}
	u := User{
		ID:           in.ID,
		Email:        in.Email,
		PasswordHash: in.PasswordHash,
		Role:         in.Role,
		CreatedAt:    time.Now().UTC(),
	}
	r.byEmail[u.Email] = u
	r.byID[u.ID] = u
	return u, nil
}

func (r *memoryUserRepo) GetUserByEmail(_ context.Context, email string) (User, error) {
	u, ok := r.byEmail[email]
	if !ok {
		return User{}, ErrUserNotFound
	}
	return u, nil
}

func (r *memoryUserRepo) GetUserByID(_ context.Context, id uuid.UUID) (User, error) {
	u, ok := r.byID[id]
	if !ok {
		return User{}, ErrUserNotFound
	}
	return u, nil
}

func (r *memoryUserRepo) WithTx(_ pgx.Tx) UserRepository {
	return r
}

func discardAuthLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestTokenManagerVerify(t *testing.T) {
	tm, err := NewTokenManager("test-signing-secret-32-chars-min", "warticket-api", 15*time.Minute)
	if err != nil {
		t.Fatalf("new token manager: %v", err)
	}
	userID := uuid.New()

	t.Run("accepts valid HS256 token", func(t *testing.T) {
		tok, _, err := tm.Issue(userID, RoleUser)
		if err != nil {
			t.Fatalf("issue token: %v", err)
		}
		id, err := tm.Verify(tok)
		if err != nil {
			t.Fatalf("verify token: %v", err)
		}
		if id.UserID != userID || id.Role != RoleUser {
			t.Fatalf("unexpected identity: %+v", id)
		}
	})

	t.Run("rejects expired token", func(t *testing.T) {
		now := time.Now().UTC()
		expiredMgr, err := NewTokenManager("test-signing-secret-32-chars-min", "warticket-api", time.Minute)
		if err != nil {
			t.Fatalf("new manager: %v", err)
		}
		expiredMgr.nowFn = func() time.Time { return now.Add(-5 * time.Minute) }
		tok, _, err := expiredMgr.Issue(userID, RoleUser)
		if err != nil {
			t.Fatalf("issue expired token: %v", err)
		}

		if _, err := tm.Verify(tok); !errors.Is(err, ErrInvalidToken) {
			t.Fatalf("expected ErrInvalidToken for expired jwt, got %v", err)
		}
	})

	t.Run("rejects wrong signature", func(t *testing.T) {
		otherMgr, err := NewTokenManager("different-secret-key-for-signing", "warticket-api", time.Hour)
		if err != nil {
			t.Fatalf("new manager: %v", err)
		}
		tok, _, err := otherMgr.Issue(userID, RoleAdmin)
		if err != nil {
			t.Fatalf("issue token: %v", err)
		}
		if _, err := tm.Verify(tok); !errors.Is(err, ErrInvalidToken) {
			t.Fatalf("expected ErrInvalidToken for wrong signature, got %v", err)
		}
	})

	t.Run("rejects alg none attack token", func(t *testing.T) {
		header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`))
		payloadJSON := `{"sub":"` + userID.String() + `","role":"admin","iss":"warticket-api","exp":` + "4102444800" + `}`
		payload := base64.RawURLEncoding.EncodeToString([]byte(payloadJSON))
		unsigned := header + "." + payload + "."

		if _, err := tm.Verify(unsigned); !errors.Is(err, ErrInvalidToken) {
			t.Fatalf("expected ErrInvalidToken for alg:none, got %v", err)
		}
	})
}

func TestServiceRegisterAndLogin(t *testing.T) {
	repo := newMemoryUserRepo()
	tm, err := NewTokenManager("test-signing-secret-32-chars-min", "warticket-api", time.Hour)
	if err != nil {
		t.Fatalf("new token manager: %v", err)
	}
	svc, err := NewServiceWithCost(repo, tm, bcrypt.MinCost)
	if err != nil {
		t.Fatalf("new service: %v", err)
	}

	rawPass := "S3cur3P@ssword!"
	created, err := svc.Register(context.Background(), "Alice@Example.com", rawPass)
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	if created.Email != "alice@example.com" || created.Role != RoleUser {
		t.Fatalf("unexpected registered user: %+v", created)
	}

	// Stored password must be bcrypt hash, never plaintext.
	stored := repo.byEmail["alice@example.com"]
	if stored.PasswordHash == rawPass || !strings.HasPrefix(stored.PasswordHash, "$2") {
		t.Fatalf("password was not hashed properly: %q", stored.PasswordHash)
	}

	// Duplicate email returns ErrEmailTaken (409 at HTTP layer).
	if _, err := svc.Register(context.Background(), "alice@example.com", rawPass); !errors.Is(err, ErrEmailTaken) {
		t.Fatalf("expected ErrEmailTaken, got %v", err)
	}

	// Valid login succeeds and returns verifiable JWT.
	loginRes, err := svc.Login(context.Background(), "alice@example.com", rawPass)
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	id, err := tm.Verify(loginRes.AccessToken)
	if err != nil || id.UserID != created.ID {
		t.Fatalf("verify login token failed: id=%+v err=%v", id, err)
	}

	// Wrong password and unknown email produce identical ErrInvalidCredentials.
	_, errWrongPass := svc.Login(context.Background(), "alice@example.com", "wrong-password")
	_, errUnknownEmail := svc.Login(context.Background(), "nobody@example.com", rawPass)
	if !errors.Is(errWrongPass, ErrInvalidCredentials) || !errors.Is(errUnknownEmail, ErrInvalidCredentials) {
		t.Fatalf("expected ErrInvalidCredentials for both, got wrongPass=%v unknownEmail=%v", errWrongPass, errUnknownEmail)
	}
	if errWrongPass.Error() != errUnknownEmail.Error() {
		t.Fatalf("login errors diverged: %q vs %q", errWrongPass.Error(), errUnknownEmail.Error())
	}
}

func TestAuthMiddlewareAndRoleEnforcement(t *testing.T) {
	tm, err := NewTokenManager("test-signing-secret-32-chars-min", "warticket-api", time.Hour)
	if err != nil {
		t.Fatalf("new token manager: %v", err)
	}
	userToken, _, err := tm.Issue(uuid.New(), RoleUser)
	if err != nil {
		t.Fatalf("issue user token: %v", err)
	}
	adminToken, _, err := tm.Issue(uuid.New(), RoleAdmin)
	if err != nil {
		t.Fatalf("issue admin token: %v", err)
	}

	expiredMgr, err := NewTokenManager("test-signing-secret-32-chars-min", "warticket-api", time.Minute)
	if err != nil {
		t.Fatalf("new expired manager: %v", err)
	}
	expiredMgr.nowFn = func() time.Time { return time.Now().UTC().Add(-10 * time.Minute) }
	expiredToken, _, err := expiredMgr.Issue(uuid.New(), RoleAdmin)
	if err != nil {
		t.Fatalf("issue expired token: %v", err)
	}

	otherMgr, err := NewTokenManager("wrong-secret-32-chars-minimum-xx", "warticket-api", time.Hour)
	if err != nil {
		t.Fatalf("new other manager: %v", err)
	}
	wrongSigToken, _, err := otherMgr.Issue(uuid.New(), RoleAdmin)
	if err != nil {
		t.Fatalf("issue wrong sig token: %v", err)
	}

	log := discardAuthLogger()
	r := chi.NewRouter()
	r.Group(func(pr chi.Router) {
		pr.Use(RequireAuth(tm, log))
		pr.Use(RequireRole(RoleAdmin, log))
		pr.Get("/v1/admin/ping", func(w http.ResponseWriter, r *http.Request) {
			id, ok := UserFromContext(r.Context())
			if !ok {
				t.Error("expected identity in context")
			}
			httpx.WriteJSON(w, log, http.StatusOK, map[string]string{"role": id.Role})
		})
	})

	tests := []struct {
		name       string
		authHeader string
		wantStatus int
	}{
		{name: "missing header -> 401", authHeader: "", wantStatus: http.StatusUnauthorized},
		{name: "malformed header -> 401", authHeader: "Token abc", wantStatus: http.StatusUnauthorized},
		{name: "expired token -> 401", authHeader: "Bearer " + expiredToken, wantStatus: http.StatusUnauthorized},
		{name: "wrong signature -> 401", authHeader: "Bearer " + wrongSigToken, wantStatus: http.StatusUnauthorized},
		{name: "regular user on admin endpoint -> 403", authHeader: "Bearer " + userToken, wantStatus: http.StatusForbidden},
		{name: "admin user on admin endpoint -> 200", authHeader: "Bearer " + adminToken, wantStatus: http.StatusOK},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1/admin/ping", nil)
			if tc.authHeader != "" {
				req.Header.Set("Authorization", tc.authHeader)
			}
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("expected %d, got %d (body: %s)", tc.wantStatus, rec.Code, rec.Body.String())
			}
		})
	}
}

func TestAuthHandlerHTTP(t *testing.T) {
	repo := newMemoryUserRepo()
	tm, err := NewTokenManager("test-signing-secret-32-chars-min", "warticket-api", time.Hour)
	if err != nil {
		t.Fatalf("new token manager: %v", err)
	}
	svc, err := NewServiceWithCost(repo, tm, bcrypt.MinCost)
	if err != nil {
		t.Fatalf("new service: %v", err)
	}

	r := chi.NewRouter()
	NewHandler(svc, discardAuthLogger()).RegisterRoutes(r)

	// 1. Register 201
	req := httptest.NewRequest(http.MethodPost, "/v1/auth/register", strings.NewReader(`{"email":"bob@example.com","password":"Password123!"}`))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "Password123!") || strings.Contains(rec.Body.String(), "password_hash") {
		t.Fatalf("register response leaked password data: %s", rec.Body.String())
	}

	// 2. Duplicate register 409
	reqDup := httptest.NewRequest(http.MethodPost, "/v1/auth/register", strings.NewReader(`{"email":"bob@example.com","password":"Password123!"}`))
	recDup := httptest.NewRecorder()
	r.ServeHTTP(recDup, reqDup)
	if recDup.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d: %s", recDup.Code, recDup.Body.String())
	}

	// 3. Login 200
	reqLogin := httptest.NewRequest(http.MethodPost, "/v1/auth/login", strings.NewReader(`{"email":"bob@example.com","password":"Password123!"}`))
	recLogin := httptest.NewRecorder()
	r.ServeHTTP(recLogin, reqLogin)
	if recLogin.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", recLogin.Code, recLogin.Body.String())
	}
	var res LoginResult
	if err := json.NewDecoder(recLogin.Body).Decode(&res); err != nil {
		t.Fatalf("decode login response: %v", err)
	}
	if res.AccessToken == "" || res.TokenType != "Bearer" {
		t.Fatalf("unexpected login response: %+v", res)
	}

	// 4. Login wrong password vs unknown email -> same 401 message
	reqBad1 := httptest.NewRequest(http.MethodPost, "/v1/auth/login", strings.NewReader(`{"email":"bob@example.com","password":"wrong"}`))
	recBad1 := httptest.NewRecorder()
	r.ServeHTTP(recBad1, reqBad1)

	reqBad2 := httptest.NewRequest(http.MethodPost, "/v1/auth/login", strings.NewReader(`{"email":"ghost@example.com","password":"Password123!"}`))
	recBad2 := httptest.NewRecorder()
	r.ServeHTTP(recBad2, reqBad2)

	if recBad1.Code != http.StatusUnauthorized || recBad2.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for both, got %d and %d", recBad1.Code, recBad2.Code)
	}
	if recBad1.Body.String() != recBad2.Body.String() {
		t.Fatalf("login error responses differ: %q vs %q", recBad1.Body.String(), recBad2.Body.String())
	}
}
