//go:build integration || e2e

package testutil

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5" // registers pgx5:// driver
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"
)

// containerStartupTimeout bounds how long a test container may take to become ready. The packages of
// `make test-integration` start their containers at the same time, so a slow machine needs more than the 60 s
// testcontainers default.
const containerStartupTimeout = 3 * time.Minute

// Host-port checks fail fast and the container is started again: on Docker Desktop (WSL 2) a randomly published
// port has occasionally stayed unreachable while the server inside was ready (W4-07: once for PostgreSQL after
// 180 s, once for Redis). A new container gets a new random host port. The failing port is part of the error.
const (
	hostPortTimeout    = 45 * time.Second
	startAttempts      = 3
	startRetryLogTitle = "testutil: %s container attempt %d of %d failed, starting a new one: %v\n"
)

// startWithRetries calls start up to startAttempts times until it succeeds; start must clean up after itself.
func startWithRetries[T any](ctx context.Context, name string, start func(context.Context) (T, error)) (T, error) {
	var errs []error
	for attempt := 1; attempt <= startAttempts; attempt++ {
		env, err := start(ctx)
		if err == nil {
			return env, nil
		}
		errs = append(errs, fmt.Errorf("attempt %d: %w", attempt, err))
		if ctx.Err() != nil || attempt == startAttempts {
			break
		}
		fmt.Fprintf(os.Stderr, startRetryLogTitle, name, attempt, startAttempts, err)
	}
	var zero T
	return zero, errors.Join(errs...)
}

const (
	// PostgresImage is pinned to match deploy/docker-compose.dev.yml.
	PostgresImage = "postgres:16.16-alpine"
	// RedisImage is pinned to match deploy/docker-compose.dev.yml.
	RedisImage = "redis:7.4.12-alpine"
)

// PostgresEnv owns a Testcontainers PostgreSQL instance with migrations applied and a pgxpool.
type PostgresEnv struct {
	Container *tcpostgres.PostgresContainer
	DSN       string
	Pool      *pgxpool.Pool
}

// RedisEnv owns a Testcontainers Redis instance and a connected go-redis client.
type RedisEnv struct {
	Container *tcredis.RedisContainer
	URL       string
	Client    *goredis.Client
}

// Stack bundles both PostgreSQL and Redis Testcontainers for package-level TestMain suites.
type Stack struct {
	Postgres *PostgresEnv
	Redis    *RedisEnv
}

// StartPostgres starts a pinned PostgreSQL container, applies all SQL migrations from migrations/,
// and returns a connected pgxpool.
func StartPostgres(ctx context.Context) (*PostgresEnv, error) {
	return startWithRetries(ctx, "postgres", startPostgresOnce)
}

func startPostgresOnce(ctx context.Context) (*PostgresEnv, error) {
	ctr, err := tcpostgres.Run(ctx, PostgresImage,
		tcpostgres.WithDatabase("warticket_test"),
		tcpostgres.WithUsername("warticket"),
		tcpostgres.WithPassword("warticket"),
		// Same checks as tcpostgres.BasicWaitStrategies, with other deadlines: that helper gives each check 60 s,
		// which the log check exceeded once every package of `make test-integration` booted its containers in
		// parallel (W4-05); the host-port check fails fast instead, see hostPortTimeout.
		testcontainers.WithWaitStrategyAndDeadline(containerStartupTimeout+hostPortTimeout,
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2).
				WithStartupTimeout(containerStartupTimeout),
			wait.ForListeningPort("5432/tcp").WithStartupTimeout(hostPortTimeout),
		),
	)
	if err != nil {
		if ctr != nil {
			if ep, epErr := ctr.PortEndpoint(ctx, "5432/tcp", ""); epErr == nil {
				err = fmt.Errorf("%w (published at %s)", err, ep)
			}
			err = errors.Join(err, testcontainers.TerminateContainer(ctr))
		}
		return nil, fmt.Errorf("start postgres container: %w", err)
	}

	cleanupOnErr := func(cause error) (*PostgresEnv, error) {
		return nil, errors.Join(cause, testcontainers.TerminateContainer(ctr))
	}

	dsn, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return cleanupOnErr(fmt.Errorf("postgres connection string: %w", err))
	}

	if err := runMigrations(dsn); err != nil {
		return cleanupOnErr(fmt.Errorf("run migrations: %w", err))
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return cleanupOnErr(fmt.Errorf("create pgxpool: %w", err))
	}

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return cleanupOnErr(fmt.Errorf("ping postgres container: %w", err))
	}

	return &PostgresEnv{
		Container: ctr,
		DSN:       dsn,
		Pool:      pool,
	}, nil
}

// TruncateAll clears all domain tables so each test starts from a clean database state.
func (p *PostgresEnv) TruncateAll(ctx context.Context) error {
	_, err := p.Pool.Exec(ctx, `
		TRUNCATE TABLE
			sales_summary,
			processed_messages,
			ticket_emails,
			tickets,
			stock_discrepancies,
			processed_webhooks,
			outbox_events,
			idempotency_keys,
			order_items,
			orders,
			reservations,
			ticket_categories,
			events,
			users
		RESTART IDENTITY CASCADE
	`)
	if err != nil {
		return fmt.Errorf("truncate tables: %w", err)
	}
	return nil
}

// Close closes the connection pool and terminates the PostgreSQL container.
func (p *PostgresEnv) Close(_ context.Context) error {
	if p == nil {
		return nil
	}
	if p.Pool != nil {
		p.Pool.Close()
	}
	if p.Container != nil {
		if err := testcontainers.TerminateContainer(p.Container); err != nil {
			return fmt.Errorf("terminate postgres container: %w", err)
		}
	}
	return nil
}

// StartRedis starts a pinned Redis container and returns a connected go-redis client.
func StartRedis(ctx context.Context) (*RedisEnv, error) {
	return startWithRetries(ctx, "redis", startRedisOnce)
}

func startRedisOnce(ctx context.Context) (*RedisEnv, error) {
	ctr, err := tcredis.Run(ctx, RedisImage,
		testcontainers.WithWaitStrategyAndDeadline(containerStartupTimeout+hostPortTimeout,
			wait.ForLog("Ready to accept connections").WithStartupTimeout(containerStartupTimeout),
			wait.ForListeningPort("6379/tcp").WithStartupTimeout(hostPortTimeout),
		),
	)
	if err != nil {
		if ctr != nil {
			if ep, epErr := ctr.PortEndpoint(ctx, "6379/tcp", ""); epErr == nil {
				err = fmt.Errorf("%w (published at %s)", err, ep)
			}
			err = errors.Join(err, testcontainers.TerminateContainer(ctr))
		}
		return nil, fmt.Errorf("start redis container: %w", err)
	}

	url, err := ctr.ConnectionString(ctx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("redis connection string: %w", err), testcontainers.TerminateContainer(ctr))
	}

	opts, err := goredis.ParseURL(url)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("parse redis url: %w", err), testcontainers.TerminateContainer(ctr))
	}

	client := goredis.NewClient(opts)
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		return nil, errors.Join(
			fmt.Errorf("ping redis container: %w", err),
			client.Close(),
			testcontainers.TerminateContainer(ctr),
		)
	}

	return &RedisEnv{
		Container: ctr,
		URL:       url,
		Client:    client,
	}, nil
}

// Flush removes all keys in the Redis test database.
func (r *RedisEnv) Flush(ctx context.Context) error {
	if err := r.Client.FlushDB(ctx).Err(); err != nil {
		return fmt.Errorf("flush redis db: %w", err)
	}
	return nil
}

// Close closes the Redis client and terminates the Redis container.
func (r *RedisEnv) Close(_ context.Context) error {
	if r == nil {
		return nil
	}
	var errs []error
	if r.Client != nil {
		if err := r.Client.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close redis client: %w", err))
		}
	}
	if r.Container != nil {
		if err := testcontainers.TerminateContainer(r.Container); err != nil {
			errs = append(errs, fmt.Errorf("terminate redis container: %w", err))
		}
	}
	return errors.Join(errs...)
}

// StartStack starts PostgreSQL (with migrations) and Redis containers concurrently.
func StartStack(ctx context.Context) (*Stack, error) {
	var (
		pgEnv    *PostgresEnv
		redisEnv *RedisEnv
		pgErr    error
		redisErr error
		wg       sync.WaitGroup
	)

	wg.Add(2)
	go func() {
		defer wg.Done()
		pgEnv, pgErr = StartPostgres(ctx)
	}()
	go func() {
		defer wg.Done()
		redisEnv, redisErr = StartRedis(ctx)
	}()
	wg.Wait()

	if pgErr != nil || redisErr != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		return nil, errors.Join(pgErr, redisErr, pgEnv.Close(cleanupCtx), redisEnv.Close(cleanupCtx))
	}

	return &Stack{
		Postgres: pgEnv,
		Redis:    redisEnv,
	}, nil
}

// Reset truncates PostgreSQL tables and flushes Redis keys between tests.
func (s *Stack) Reset(ctx context.Context) error {
	return errors.Join(s.Postgres.TruncateAll(ctx), s.Redis.Flush(ctx))
}

// Close terminates both PostgreSQL and Redis containers.
func (s *Stack) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	return errors.Join(s.Postgres.Close(ctx), s.Redis.Close(ctx))
}

// NewMigrator returns a golang-migrate instance bound to postgresDSN and the repository's migrations/
// directory, for tests that step migrations up and down. The caller must Close it.
func NewMigrator(postgresDSN string) (*migrate.Migrate, error) {
	migrationsDir, err := locateMigrationsDir()
	if err != nil {
		return nil, err
	}

	srcDriver, err := iofs.New(os.DirFS(migrationsDir), ".")
	if err != nil {
		return nil, fmt.Errorf("init iofs migration source: %w", err)
	}

	migrateURL := strings.Replace(postgresDSN, "postgres://", "pgx5://", 1)
	m, err := migrate.NewWithSourceInstance("iofs", srcDriver, migrateURL)
	if err != nil {
		return nil, fmt.Errorf("create migrate instance: %w", err)
	}
	return m, nil
}

func runMigrations(postgresDSN string) error {
	m, err := NewMigrator(postgresDSN)
	if err != nil {
		return err
	}
	upErr := m.Up()
	if errors.Is(upErr, migrate.ErrNoChange) {
		upErr = nil
	}
	srcErr, dbErr := m.Close()
	if upErr != nil {
		return errors.Join(fmt.Errorf("apply migrations up: %w", upErr), srcErr, dbErr)
	}
	return errors.Join(srcErr, dbErr)
}

func locateMigrationsDir() (string, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", errors.New("unable to resolve testutil file path")
	}
	repoRoot := filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
	dir := filepath.Join(repoRoot, "migrations")
	if _, err := os.Stat(dir); err != nil {
		return "", fmt.Errorf("migrations directory not found at %s: %w", dir, err)
	}
	return dir, nil
}
