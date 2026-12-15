// Package main seeds local development users (1 admin + sample users) and optionally
// generates bulk load-test users and JWT tokens for W5 load testing.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
)

type loadtestTokenEntry struct {
	UserID      string `json:"user_id"`
	Email       string `json:"email"`
	AccessToken string `json:"access_token"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "seed error: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	loadtestCount := flag.Int("loadtest-users", 0, "number of load-test users and JWT tokens to generate")
	outPath := flag.String("out", "", "optional output JSON file path for generated load-test tokens")
	flag.Parse()

	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	pool, err := postgres.New(ctx, postgres.Config{
		URL:             cfg.DatabaseURL,
		MaxConns:        cfg.DBMaxConns,
		MinConns:        cfg.DBMinConns,
		MaxConnLifetime: cfg.DBMaxConnLifetime,
		PingTimeout:     cfg.DBPingTimeout,
	})
	if err != nil {
		return err
	}
	defer pool.Close()

	repo := auth.NewPostgresUserRepository(pool)
	tokenMgr, err := auth.NewTokenManager(cfg.JWTSecret, cfg.JWTIssuer, cfg.JWTTTL)
	if err != nil {
		return err
	}

	adminPass := envOrDefault("SEED_ADMIN_PASSWORD", "AdminDev123!")
	userPass := envOrDefault("SEED_USER_PASSWORD", "UserDev123!")

	baseUsers := []struct {
		email string
		pass  string
		role  string
	}{
		{email: "admin@warticket.local", pass: adminPass, role: auth.RoleAdmin},
		{email: "user1@warticket.local", pass: userPass, role: auth.RoleUser},
		{email: "user2@warticket.local", pass: userPass, role: auth.RoleUser},
		{email: "user3@warticket.local", pass: userPass, role: auth.RoleUser},
	}

	for _, u := range baseUsers {
		if _, err := ensureUser(ctx, repo, u.email, u.pass, u.role); err != nil {
			return fmt.Errorf("seed user %s: %w", u.email, err)
		}
	}
	fmt.Printf("seeded %d base dev users (1 admin, 3 regular users)\n", len(baseUsers))

	if *loadtestCount > 0 {
		entries := make([]loadtestTokenEntry, 0, *loadtestCount)
		// Reuse a single bcrypt hash for synthetic loadtest accounts to keep bulk generation fast.
		hashBytes, err := bcrypt.GenerateFromPassword([]byte(userPass), auth.BcryptCost)
		if err != nil {
			return fmt.Errorf("hash loadtest password: %w", err)
		}
		hashStr := string(hashBytes)

		for i := 1; i <= *loadtestCount; i++ {
			email := fmt.Sprintf("loadtest-%04d@warticket.local", i)
			user, err := ensureUserWithHash(ctx, repo, email, hashStr, auth.RoleUser)
			if err != nil {
				return fmt.Errorf("seed loadtest user %s: %w", email, err)
			}
			tok, _, err := tokenMgr.Issue(user.ID, user.Role)
			if err != nil {
				return fmt.Errorf("issue loadtest token for %s: %w", email, err)
			}
			entries = append(entries, loadtestTokenEntry{
				UserID:      user.ID.String(),
				Email:       user.Email,
				AccessToken: tok,
			})
		}

		data, err := json.MarshalIndent(entries, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal loadtest tokens: %w", err)
		}
		if *outPath != "" {
			if err := os.WriteFile(*outPath, data, 0o600); err != nil {
				return fmt.Errorf("write tokens file: %w", err)
			}
			fmt.Printf("generated %d load-test users and tokens to %s\n", len(entries), *outPath)
		} else {
			fmt.Printf("generated %d load-test users and tokens\n", len(entries))
		}
	}

	return nil
}

func ensureUser(ctx context.Context, repo auth.UserRepository, email, password, role string) (auth.User, error) {
	existing, err := repo.GetUserByEmail(ctx, email)
	if err == nil {
		return existing, nil
	}
	if !errors.Is(err, auth.ErrUserNotFound) {
		return auth.User{}, err
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), auth.BcryptCost)
	if err != nil {
		return auth.User{}, err
	}
	return ensureUserWithHash(ctx, repo, email, string(hash), role)
}

func ensureUserWithHash(ctx context.Context, repo auth.UserRepository, email, passwordHash, role string) (auth.User, error) {
	existing, err := repo.GetUserByEmail(ctx, email)
	if err == nil {
		return existing, nil
	}
	if !errors.Is(err, auth.ErrUserNotFound) {
		return auth.User{}, err
	}
	created, err := repo.CreateUser(ctx, auth.CreateUserInput{
		ID:           uuid.New(),
		Email:        email,
		PasswordHash: passwordHash,
		Role:         role,
	})
	if errors.Is(err, auth.ErrEmailTaken) {
		return repo.GetUserByEmail(ctx, email)
	}
	return created, err
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
