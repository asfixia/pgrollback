package tstproxy

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// A failing statement on the extended protocol must undo only itself: the sandbox is one open
// transaction, so recovering from the error by restarting that transaction erases everything the
// session wrote before (seen in practice as a whole sandbox emptied by one bad query).

func setupSandboxRow(t *testing.T, testID string) (*sql.DB, context.Context, string, func()) {
	t.Helper()
	cfg := getConfigForProxyTest(t)
	if cfg == nil {
		t.SkipNow()
	}
	if !isPostgreSQLAvailable(t, cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password) {
		t.Skipf("PostgreSQL is not available at %s:%d", cfg.Postgres.Host, cfg.Postgres.Port)
	}
	db, ctx, cleanup := connectToProxyForTest(t, testID)
	db.SetMaxOpenConns(1)
	qctx, cancel := context.WithTimeout(ctx, 30*time.Second)

	tbl := fmt.Sprintf("pgrollback_keep_%d", time.Now().UnixNano())
	if _, err := db.ExecContext(qctx, fmt.Sprintf(`CREATE TABLE %s (id INTEGER PRIMARY KEY)`, tbl)); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(qctx, fmt.Sprintf(`INSERT INTO %s (id) VALUES ($1)`, tbl), 1); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	return db, qctx, tbl, func() { cancel(); cleanup() }
}

func assertSandboxRowKept(t *testing.T, db *sql.DB, ctx context.Context, tbl string) {
	t.Helper()
	var n int
	if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE id = $1`, tbl), 1).Scan(&n); err != nil {
		t.Fatalf("data written before the failing statement is gone: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected the row written before the failing statement, got %d rows", n)
	}
	// The session must also keep accepting writes.
	if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id) VALUES ($1)`, tbl), 2); err != nil {
		t.Fatalf("INSERT after the failing statement: %v", err)
	}
}

func TestExecuteErrorKeepsSandboxData(t *testing.T) {
	db, ctx, tbl, done := setupSandboxRow(t, "test_execute_error_keeps_data")
	defer done()

	// Parses fine, fails only when executed.
	var v int
	if err := db.QueryRowContext(ctx, `SELECT 1 / $1::int`, 0).Scan(&v); err == nil {
		t.Fatalf("expected division by zero")
	}
	// Constraint error on execute, the case seen with the backend's inserts.
	if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id) VALUES ($1)`, tbl), 1); err == nil {
		t.Fatalf("expected duplicate key")
	}
	assertSandboxRowKept(t, db, ctx, tbl)
}

func TestMultiStatementExecuteErrorKeepsSandboxData(t *testing.T) {
	db, ctx, tbl, done := setupSandboxRow(t, "test_multi_execute_error_keeps_data")
	defer done()

	rows, err := db.QueryContext(ctx, fmt.Sprintf(`INSERT INTO %s (id) VALUES (3); SELECT 1 / 0`, tbl))
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
		rows.Close()
	}
	if err == nil {
		t.Fatalf("expected division by zero")
	}
	assertSandboxRowKept(t, db, ctx, tbl)

	var n int
	if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE id = $1`, tbl), 3).Scan(&n); err != nil || n != 0 {
		t.Fatalf("the failed batch must apply nothing: n=%d err=%v", n, err)
	}
}

func TestPrepareErrorKeepsSandboxData(t *testing.T) {
	db, ctx, tbl, done := setupSandboxRow(t, "test_prepare_error_keeps_data")
	defer done()

	var v int
	if err := db.QueryRowContext(ctx, `SELECT id FROM pgrollback_no_such_table WHERE id = $1`, 1).Scan(&v); err == nil {
		t.Fatalf("expected undefined table")
	}
	assertSandboxRowKept(t, db, ctx, tbl)
}
