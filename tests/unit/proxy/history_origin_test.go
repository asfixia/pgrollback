package tstproxy

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Every query in the history says which client connection sent it, in both protocols, so a query
// that lands in a shared sandbox can be traced back to its connection.
func TestHistoryRecordsOriginPerConnection(t *testing.T) {
	cfg := getConfigForProxyTest(t)
	if cfg == nil {
		t.SkipNow()
	}
	if !isPostgreSQLAvailable(t, cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password) {
		t.Skipf("PostgreSQL is not available at %s:%d", cfg.Postgres.Host, cfg.Postgres.Port)
	}
	const testID = "test_history_origin"
	_, _, server, cleanup := connectToProxyForTestWithServer(t, testID)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := buildDSN(server.ListenHost(), server.ListenPort(), cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password, "pgrollback_"+testID)
	simple, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer simple.Close(context.Background())
	extended, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer extended.Close(context.Background())

	before := server.PgRollback.History.Since("", 0, 0).LastSeq
	// A named statement, as PDO sends them. It runs first: a second connection's first Prepare
	// right after another connection's query gets "conn busy" (a separate, older bug).
	if _, err := extended.Prepare(ctx, "origin_stmt", `SELECT $1::text`, nil); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if res := extended.ExecPrepared(ctx, "origin_stmt", [][]byte{[]byte("origin-extended")}, nil, nil).Read(); res.Err != nil {
		t.Fatalf("extended: %v", res.Err)
	}
	if _, err := simple.Exec(ctx, `SELECT 'origin-simple'`).ReadAll(); err != nil {
		t.Fatalf("simple: %v", err)
	}

	// The proxy finishes a record right after replying, so the client can read its result first.
	page := server.PgRollback.History.Since(testID, before, 0)
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		running := false
		for _, e := range page.Entries {
			running = running || e.Running
		}
		if !running {
			break
		}
		time.Sleep(10 * time.Millisecond)
		page = server.PgRollback.History.Since(testID, before, 0)
	}
	conns := map[string]uint64{}
	for _, e := range page.Entries {
		if e.RemoteAddr == "" || e.AppName != "pgrollback_"+testID || e.Database != cfg.Postgres.Database || e.Running {
			t.Errorf("entry %d %q: origin %+v, want remote addr, app name, database and finished", e.Seq, e.Query, e)
		}
		switch e.Query {
		case `SELECT 'origin-simple'`, `SELECT 'origin-extended'::text`:
			conns[e.Query] = e.Conn
		}
	}
	if len(conns) != 2 {
		t.Fatalf("history after seq %d = %+v, want both queries", before, page.Entries)
	}
	if conns[`SELECT 'origin-simple'`] == conns[`SELECT 'origin-extended'::text`] {
		t.Errorf("both queries have conn %d, want one per client connection", conns[`SELECT 'origin-simple'`])
	}
}
