package tstproxy

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

func connectRaw(t *testing.T, testID string) *pgconn.PgConn {
	t.Helper()
	cfg := getConfigForProxyTest(t)
	if cfg == nil {
		t.SkipNow()
	}
	if !isPostgreSQLAvailable(t, cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password) {
		t.Skipf("PostgreSQL is not available at %s:%d", cfg.Postgres.Host, cfg.Postgres.Port)
	}
	_, _, server, cleanup := connectToProxyForTestWithServer(t, testID)
	t.Cleanup(cleanup)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := buildDSN(server.ListenHost(), server.ListenPort(), cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password, "pgrollback_"+testID)
	c, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { c.Close(context.Background()) })
	return c
}

// The "stop" button of psql, pgAdmin and DBeaver sends a CancelRequest with the key the server
// gave at startup; the running query must stop, and the sandbox must stay usable.
func TestCancelRequestStopsRunningQuery(t *testing.T) {
	c := connectRaw(t, "test_cancel_request")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := c.CancelRequest(ctx); err != nil {
		t.Fatalf("cancel while idle: %v", err)
	}
	if _, err := c.Exec(ctx, `SELECT 1`).ReadAll(); err != nil {
		t.Fatalf("query after a cancel sent while idle: %v", err)
	}

	done := make(chan error, 1)
	start := time.Now()
	go func() { _, err := c.Exec(ctx, `SELECT pg_sleep(10)`).ReadAll(); done <- err }()
	time.Sleep(500 * time.Millisecond)
	if err := c.CancelRequest(ctx); err != nil {
		t.Fatalf("CancelRequest: %v", err)
	}
	err := <-done
	elapsed := time.Since(start)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "57014" {
		t.Fatalf("query error = %v, want query_canceled (57014)", err)
	}
	if elapsed > 5*time.Second {
		t.Errorf("query ended after %v, want it stopped shortly after the cancel", elapsed)
	}
	if _, err := c.Exec(ctx, `SELECT 1`).ReadAll(); err != nil {
		t.Fatalf("sandbox unusable after cancel: %v", err)
	}
}

type portalReply struct {
	rows      int
	suspended bool
	completed bool
	err       string
}

func readUntil(t *testing.T, fe *pgproto3.Frontend, stopAtReady bool) []portalReply {
	t.Helper()
	var out []portalReply
	cur := portalReply{}
	for {
		m, err := fe.Receive()
		if err != nil {
			t.Fatalf("receive: %v", err)
		}
		switch m := m.(type) {
		case *pgproto3.DataRow:
			cur.rows++
		case *pgproto3.PortalSuspended:
			cur.suspended = true
			out = append(out, cur)
			cur = portalReply{}
		case *pgproto3.CommandComplete:
			cur.completed = true
			out = append(out, cur)
			cur = portalReply{}
		case *pgproto3.ErrorResponse:
			cur.err = m.Message
			out = append(out, cur)
			cur = portalReply{}
		case *pgproto3.ReadyForQuery:
			if stopAtReady {
				return out
			}
		}
	}
}

// pgjdbc with a fetch size (DBeaver) reads a portal in chunks: Execute with a row limit returns
// that many rows and PortalSuspended, and the next Execute of the portal continues, also after a
// Sync inside a transaction block.
func TestExecuteRowLimitSuspendsPortal(t *testing.T) {
	c := connectRaw(t, "test_execute_row_limit")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	fe := c.Frontend()
	send := func(msgs ...pgproto3.FrontendMessage) {
		for _, m := range msgs {
			fe.Send(m)
		}
		if err := fe.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	send(&pgproto3.Parse{Name: "five", Query: `SELECT g FROM generate_series(1,5) g`},
		&pgproto3.Bind{PreparedStatement: "five"},
		&pgproto3.Execute{MaxRows: 2},
		&pgproto3.Execute{MaxRows: 2},
		&pgproto3.Execute{MaxRows: 2},
		&pgproto3.Sync{})
	got := readUntil(t, fe, true)
	want := []portalReply{{rows: 2, suspended: true}, {rows: 2, suspended: true}, {rows: 1, completed: true}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("chunks = %+v, want %+v", got, want)
	}

	// Inside BEGIN the portal survives Sync, as pgjdbc relies on.
	if _, err := c.Exec(ctx, `BEGIN`).ReadAll(); err != nil {
		t.Fatal(err)
	}
	send(&pgproto3.Bind{DestinationPortal: "cur", PreparedStatement: "five"}, &pgproto3.Execute{Portal: "cur", MaxRows: 3}, &pgproto3.Sync{})
	first := readUntil(t, fe, true)
	send(&pgproto3.Execute{Portal: "cur", MaxRows: 3}, &pgproto3.Sync{})
	second := readUntil(t, fe, true)
	if len(first) != 1 || first[0] != (portalReply{rows: 3, suspended: true}) || len(second) != 1 || second[0] != (portalReply{rows: 2, completed: true}) {
		t.Fatalf("in transaction: first %+v, second %+v; want 3 rows suspended, then 2 rows complete", first, second)
	}
	if _, err := c.Exec(ctx, `COMMIT`).ReadAll(); err != nil {
		t.Fatal(err)
	}

	// Without a limit nothing changes: every row, then CommandComplete.
	send(&pgproto3.Bind{PreparedStatement: "five"}, &pgproto3.Execute{}, &pgproto3.Sync{})
	if all := readUntil(t, fe, true); len(all) != 1 || all[0] != (portalReply{rows: 5, completed: true}) {
		t.Fatalf("no limit = %+v, want 5 rows complete", all)
	}
}
