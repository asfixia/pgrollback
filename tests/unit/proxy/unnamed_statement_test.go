package tstproxy

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// pgconn.ExecParams (and pgx without a statement cache) sends Parse/Bind/Describe/Execute/Sync
// with the unnamed statement. PostgreSQL drops the unnamed statement on the next simple Query,
// which the proxy runs itself (guard savepoints), and two client connections of one sandbox share
// it on the backend; each client's unnamed statement must still reach its own Execute.
func TestUnnamedStatementViaExecParams(t *testing.T) {
	cfg := getConfigForProxyTest(t)
	if cfg == nil {
		t.SkipNow()
	}
	if !isPostgreSQLAvailable(t, cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password) {
		t.Skipf("PostgreSQL is not available at %s:%d", cfg.Postgres.Host, cfg.Postgres.Port)
	}
	const testID = "test_unnamed_statement"
	_, _, server, cleanup := connectToProxyForTestWithServer(t, testID)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := buildDSN(server.ListenHost(), server.ListenPort(), cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password, "pgrollback_"+testID)
	a, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect a: %v", err)
	}
	defer a.Close(context.Background())
	b, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect b: %v", err)
	}
	defer b.Close(context.Background())

	read := func(c *pgconn.PgConn, sql, arg string) string {
		t.Helper()
		res := c.ExecParams(ctx, sql, [][]byte{[]byte(arg)}, nil, nil, nil).Read()
		if res.Err != nil {
			t.Fatalf("%s with %q: %v", sql, arg, res.Err)
		}
		if len(res.Rows) != 1 {
			t.Fatalf("%s with %q: %d rows, want 1", sql, arg, len(res.Rows))
		}
		return string(res.Rows[0][0])
	}

	for i, arg := range []string{"first", "second"} {
		if got := read(a, `SELECT $1::text || '-a'`, arg); got != arg+"-a" {
			t.Errorf("round %d, a: got %q", i, got)
		}
		if got := read(b, `SELECT upper($1::text)`, arg); got != map[string]string{"first": "FIRST", "second": "SECOND"}[arg] {
			t.Errorf("round %d, b: got %q", i, got)
		}
	}
	if res := a.ExecParams(ctx, `CREATE TEMP TABLE unnamed_t (v text)`, nil, nil, nil, nil).Read(); res.Err != nil {
		t.Fatalf("create: %v", res.Err)
	}
	if res := a.ExecParams(ctx, `INSERT INTO unnamed_t VALUES ($1)`, [][]byte{[]byte("x")}, nil, nil, nil).Read(); res.Err != nil {
		t.Fatalf("insert: %v", res.Err)
	}
	if got := read(a, `SELECT count(*)::text FROM unnamed_t WHERE v = $1`, "x"); got != "1" {
		t.Errorf("count = %q, want 1", got)
	}
}
