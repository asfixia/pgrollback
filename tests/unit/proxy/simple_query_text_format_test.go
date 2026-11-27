package tstproxy

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// A simple-protocol Query (psql, PDO with emulated prepares, pgAdmin) always reads results as text:
// the proxy must not hand it the binary values pgx receives by default.
func TestSimpleQueryReturnsTextValues(t *testing.T) {
	cfg := getConfigForProxyTest(t)
	if cfg == nil {
		t.SkipNow()
	}
	if !isPostgreSQLAvailable(t, cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password) {
		t.Skipf("PostgreSQL is not available at %s:%d", cfg.Postgres.Host, cfg.Postgres.Port)
	}
	_, _, server, cleanup := connectToProxyForTestWithServer(t, "test_simple_query_text")
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := buildDSN(server.ListenHost(), server.ListenPort(), cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password, "pgrollback_test_simple_query_text")
	conn, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close(context.Background())

	results, err := conn.Exec(ctx, `SELECT 1::int4, 42::int8, 2.5::numeric, true, DATE '2026-11-27', 'a'::text`).ReadAll()
	if err != nil {
		t.Fatalf("simple query: %v", err)
	}
	if len(results) != 1 || len(results[0].Rows) != 1 {
		t.Fatalf("expected one row, got %+v", results)
	}
	for i, f := range results[0].FieldDescriptions {
		if f.Format != 0 {
			t.Errorf("column %d: RowDescription format %d, simple protocol is always text (0)", i, f.Format)
		}
	}
	want := []string{"1", "42", "2.5", "t", "2026-11-27", "a"}
	for i, raw := range results[0].Rows[0] {
		if string(raw) != want[i] {
			t.Errorf("column %d: got %q, want %q", i, raw, want[i])
		}
	}

	// RETURNING goes through the synthetic RowDescription path.
	tbl := "pgrollback_text_" + time.Now().Format("150405")
	if _, err := conn.Exec(ctx, `CREATE TABLE `+tbl+` (id bigserial PRIMARY KEY, n int4)`).ReadAll(); err != nil {
		t.Fatalf("create: %v", err)
	}
	ret, err := conn.Exec(ctx, `INSERT INTO `+tbl+` (n) VALUES (12345678) RETURNING id, n`).ReadAll()
	if err != nil {
		t.Fatalf("insert returning: %v", err)
	}
	if got := ret[0].Rows[0]; string(got[0]) != "1" || string(got[1]) != "12345678" {
		t.Errorf("RETURNING id, n: got %q, %q, want \"1\", \"12345678\"", got[0], got[1])
	}
}
