package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5" // pgx5:// driver
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"golang.org/x/crypto/bcrypt"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
)

// Category is one ticket category of the load-test event.
type Category struct {
	ID    uuid.UUID `json:"id"`
	Name  string    `json:"name"`
	Quota int32     `json:"quota"`
}

// Run describes a seeded run; k6 and verify read it from run.json.
type Run struct {
	EventID      uuid.UUID  `json:"event_id"`
	Categories   []Category `json:"categories"`
	ExpectedSold int64      `json:"expected_sold"`
	Buyers       int        `json:"buyers"`
	SeededAt     time.Time  `json:"seeded_at"`
	TokensExpire time.Time  `json:"tokens_expire"`
}

// Buyer is one virtual user: its access token and the client address k6 puts in X-Forwarded-For.
type Buyer struct {
	Token string `json:"token"`
	IP    string `json:"ip"`
}

// parseCategories reads "VIP:200,Festival:800".
func parseCategories(spec string) ([]Category, error) {
	var out []Category
	seen := map[string]bool{}
	for part := range strings.SplitSeq(spec, ",") {
		name, quota, ok := strings.Cut(strings.TrimSpace(part), ":")
		n, err := strconv.ParseInt(strings.TrimSpace(quota), 10, 32)
		name = strings.TrimSpace(name)
		if !ok || err != nil || name == "" || n < 1 || seen[name] {
			return nil, fmt.Errorf("categories %q must look like VIP:200,Festival:800 with distinct names and positive quotas", spec)
		}
		seen[name] = true
		out = append(out, Category{Name: name, Quota: int32(n)})
	}
	return out, nil
}

// buyerIP gives buyer i (0-based) its own address in 10.0.0.0/8, never a network or broadcast address.
func buyerIP(i int) string {
	return fmt.Sprintf("10.%d.%d.%d", 20+i/(250*250), (i/250)%250, i%250+1)
}

func runSeed(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("seed", flag.ContinueOnError)
	buyers := fs.Int("users", 5000, "number of buyers (virtual users)")
	cats := fs.String("categories", "VIP:200,Festival:800", "event categories as name:quota, comma separated")
	api := fs.String("api", "http://127.0.0.1:18082", "API base URL")
	outDir := fs.String("out", "loadtest/data", "directory for users.json and run.json")
	migrations := fs.String("migrations", "migrations", "migrations directory")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *buyers < 1 || *buyers > 100_000 {
		return fmt.Errorf("-users must be between 1 and 100000, got %d", *buyers)
	}
	categories, err := parseCategories(*cats)
	if err != nil {
		return err
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if err := guardDatabase(cfg.DatabaseURL); err != nil {
		return err
	}

	if err := migrateUp(*migrations, cfg.DatabaseURL); err != nil {
		return err
	}
	pool, err := postgres.New(ctx, postgres.Config{URL: cfg.DatabaseURL, MaxConns: 4, MinConns: 1,
		MaxConnLifetime: time.Hour, PingTimeout: 5 * time.Second})
	if err != nil {
		return err
	}
	defer pool.Close()

	tokens, err := auth.NewTokenManager(cfg.JWTSecret, cfg.JWTIssuer, cfg.JWTTTL)
	if err != nil {
		return err
	}
	// One bcrypt hash for every synthetic account: nobody logs in with a password during the test.
	hash, err := bcrypt.GenerateFromPassword([]byte(uuid.NewString()), auth.BcryptCost)
	if err != nil {
		return err
	}
	stamp := time.Now().UTC()
	tag := stamp.Format("20060102t150405")
	adminID := uuid.New()
	rows := [][]any{{adminID, "lt-admin-" + tag + "@loadtest.local", string(hash), auth.RoleAdmin}}
	ids := make([]uuid.UUID, *buyers)
	for i := range ids {
		ids[i] = uuid.New()
		rows = append(rows, []any{ids[i], fmt.Sprintf("lt-%s-%05d@loadtest.local", tag, i+1), string(hash), auth.RoleUser})
	}
	n, err := pool.CopyFrom(ctx, pgx.Identifier{"users"}, []string{"id", "email", "password_hash", "role"}, pgx.CopyFromRows(rows))
	if err != nil {
		return fmt.Errorf("insert users: %w", err)
	}
	adminToken, expires, err := tokens.Issue(adminID, auth.RoleAdmin)
	if err != nil {
		return err
	}
	list := make([]Buyer, len(ids))
	for i, id := range ids {
		tok, _, err := tokens.Issue(id, auth.RoleUser)
		if err != nil {
			return err
		}
		list[i] = Buyer{Token: tok, IP: buyerIP(i)}
	}

	run, err := createEvent(ctx, *api, adminToken, categories, stamp)
	if err != nil {
		return err
	}
	run.Buyers, run.SeededAt, run.TokensExpire = *buyers, stamp, expires
	if err := os.MkdirAll(*outDir, 0o700); err != nil {
		return err
	}
	if err := writeJSON(filepath.Join(*outDir, "users.json"), map[string]any{"users": list}); err != nil {
		return err
	}
	if err := writeJSON(filepath.Join(*outDir, "run.json"), run); err != nil {
		return err
	}
	// The admin's token, to watch GET /v1/admin/events/{id}/stats (and /admin) during the run. Gitignored, 0600.
	if err := writeJSON(filepath.Join(*outDir, "admin.json"), map[string]string{"token": adminToken}); err != nil {
		return err
	}
	fmt.Printf("seeded %d users (%d buyers + 1 admin), event %s with %d tickets in %d categories; tokens valid until %s\n",
		n, *buyers, run.EventID, run.ExpectedSold, len(run.Categories), expires.Format(time.RFC3339))
	fmt.Printf("wrote %s/users.json, run.json and admin.json\n", *outDir)
	return nil
}

func runMigrate(args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	migrations := fs.String("migrations", "migrations", "migrations directory")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if err := guardDatabase(cfg.DatabaseURL); err != nil {
		return err
	}
	if err := migrateUp(*migrations, cfg.DatabaseURL); err != nil {
		return err
	}
	fmt.Println("load-test database migrated")
	return nil
}

func migrateUp(dir, dsn string) (err error) {
	src, err := iofs.New(os.DirFS(dir), ".")
	if err != nil {
		return fmt.Errorf("read migrations: %w", err)
	}
	m, err := migrate.NewWithSourceInstance("iofs", src, strings.Replace(dsn, "postgres://", "pgx5://", 1))
	if err != nil {
		return fmt.Errorf("open migrations: %w", err)
	}
	defer func() {
		srcErr, dbErr := m.Close()
		err = errors.Join(err, srcErr, dbErr)
	}()
	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return fmt.Errorf("migrate up: %w", err)
	}
	return nil
}

// createEvent creates the event through the admin API, the same path an organiser uses.
func createEvent(ctx context.Context, api, adminToken string, cats []Category, now time.Time) (Run, error) {
	body := map[string]any{
		"name": "Load test " + now.Format("2006-01-02 15:04:05"), "venue": "k6",
		"starts_at":      now.Add(24 * time.Hour).Format(time.RFC3339),
		"sale_starts_at": now.Add(-time.Minute).Format(time.RFC3339),
		"sale_ends_at":   now.Add(3 * time.Hour).Format(time.RFC3339),
		"status":         "PUBLISHED",
	}
	reqCats := make([]map[string]any, len(cats))
	for i, c := range cats {
		reqCats[i] = map[string]any{"name": c.Name, "price_idr": 150000, "quota": c.Quota}
	}
	body["categories"] = reqCats
	raw, err := json.Marshal(body)
	if err != nil {
		return Run{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, api+"/v1/admin/events", bytes.NewReader(raw))
	if err != nil {
		return Run{}, err
	}
	req.Header.Set("Authorization", "Bearer "+adminToken)
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return Run{}, fmt.Errorf("create event (is the load-test API running? make loadtest-up): %w", err)
	}
	resBody, err := io.ReadAll(res.Body)
	if cerr := res.Body.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return Run{}, err
	}
	if res.StatusCode != http.StatusCreated {
		return Run{}, fmt.Errorf("create event: %d %s", res.StatusCode, resBody)
	}
	var created struct {
		ID         uuid.UUID `json:"id"`
		Categories []struct {
			ID    uuid.UUID `json:"id"`
			Name  string    `json:"name"`
			Quota int32     `json:"quota"`
		} `json:"categories"`
	}
	if err := json.Unmarshal(resBody, &created); err != nil {
		return Run{}, fmt.Errorf("decode created event: %w", err)
	}
	run := Run{EventID: created.ID}
	for _, c := range created.Categories {
		run.Categories = append(run.Categories, Category{ID: c.ID, Name: c.Name, Quota: c.Quota})
		run.ExpectedSold += int64(c.Quota)
	}
	return run, nil
}

func writeJSON(path string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0o600)
}
