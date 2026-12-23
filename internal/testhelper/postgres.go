//go:build integration

package testhelper

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

var (
	pgOnce sync.Once
	pgDSN  string
	pgErr  error
)

// Postgres returns a DSN for a fresh Postgres container with all goose
// migrations applied. The container is started on the first call in this
// test process and reused by every subsequent call.
func Postgres(t *testing.T) string {
	t.Helper()

	pgOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		c, err := postgres.Run(ctx, "postgres:16-alpine",
			postgres.WithDatabase("etl"),
			postgres.WithUsername("etl"),
			postgres.WithPassword("etl"),
		)
		if err != nil {
			pgErr = fmt.Errorf("start postgres container: %w", err)
			return
		}

		dsn, err := c.ConnectionString(ctx, "sslmode=disable")
		if err != nil {
			pgErr = fmt.Errorf("get postgres connection string: %w", err)
			return
		}

		if err := applyMigrations(dsn); err != nil {
			pgErr = fmt.Errorf("apply migrations: %w", err)
			return
		}

		pgDSN = dsn
	})

	if pgErr != nil {
		t.Fatalf("postgres testcontainer: %v", pgErr)
	}
	return pgDSN
}

// applyMigrations opens a database/sql connection to the DSN and runs all
// goose migrations from the repo's migrations/ directory.
func applyMigrations(dsn string) error {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return fmt.Errorf("sql.Open: %w", err)
	}
	defer db.Close()

	// Retry Ping. postgres:16-alpine logs "database system is ready to
	// accept connections" twice — once from the temporary init server,
	// then again when the real server starts. The container's "ready" event
	// fires on the first occurrence, so Ping can hit the connection-reset
	// window between the two servers.
	var pingErr error
	for i := 0; i < 30; i++ {
		pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		pingErr = db.PingContext(pingCtx)
		cancel()
		if pingErr == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if pingErr != nil {
		return fmt.Errorf("db.Ping after retries: %w", pingErr)
	}

	// Locate migrations/ relative to this source file so the path is
	// correct regardless of the test's working directory.
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		return fmt.Errorf("runtime.Caller failed")
	}
	migrationsDir := filepath.Join(filepath.Dir(thisFile), "..", "..", "migrations")

	if err := goose.SetDialect("postgres"); err != nil {
		return fmt.Errorf("goose.SetDialect: %w", err)
	}
	if err := goose.Up(db, migrationsDir); err != nil {
		return fmt.Errorf("goose.Up: %w", err)
	}
	return nil
}
