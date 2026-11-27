package tstproxy

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Two client connections share one sandbox (one PostgreSQL connection). A client may send its next
// message the moment the other connection's client got ReadyForQuery; the proxy must not still be
// using the shared connection then, or the second client gets "conn busy".
func TestSecondConnectionRightAfterAnotherConnectionsSelect(t *testing.T) {
	cfg := getConfigForProxyTest(t)
	if cfg == nil {
		t.SkipNow()
	}
	if !isPostgreSQLAvailable(t, cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password) {
		t.Skipf("PostgreSQL is not available at %s:%d", cfg.Postgres.Host, cfg.Postgres.Port)
	}
	const testID = "test_shared_conn_busy"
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

	for i := 0; i < 20; i++ {
		if _, err := a.Exec(ctx, `SELECT 1`).ReadAll(); err != nil {
			t.Fatalf("round %d, select on a: %v", i, err)
		}
		if _, err := b.Prepare(ctx, fmt.Sprintf("s%d", i), `SELECT $1::int`, nil); err != nil {
			t.Fatalf("round %d, prepare on b right after a's select: %v", i, err)
		}
		if _, err := b.Exec(ctx, `SELECT 2`).ReadAll(); err != nil {
			t.Fatalf("round %d, select on b: %v", i, err)
		}
		if _, err := a.Exec(ctx, `SELECT 3`).ReadAll(); err != nil {
			t.Fatalf("round %d, select on a right after b's select: %v", i, err)
		}
	}
}
