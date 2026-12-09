package tstproxy

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// Simple-protocol results must be PostgreSQL's own: clients read columns by name and type, libpq
// (psql, PDO rowCount) rejects an INSERT tag without the oid field, and drivers act on SQLSTATEs.
func TestSimpleQueryKeepsColumnNamesAndCommandTags(t *testing.T) {
	cfg := getConfigForProxyTest(t)
	if cfg == nil {
		t.SkipNow()
	}
	if !isPostgreSQLAvailable(t, cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password) {
		t.Skipf("PostgreSQL is not available at %s:%d", cfg.Postgres.Host, cfg.Postgres.Port)
	}
	_, _, server, cleanup := connectToProxyForTestWithServer(t, "test_simple_query_shape")
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := buildDSN(server.ListenHost(), server.ListenPort(), cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password, "pgrollback_test_simple_query_shape")
	conn, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close(context.Background())

	exec := func(q string) *pgconn.Result {
		t.Helper()
		results, err := conn.Exec(ctx, q).ReadAll()
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return results[len(results)-1]
	}
	names := func(r *pgconn.Result) []string {
		var out []string
		for _, f := range r.FieldDescriptions {
			out = append(out, f.Name)
		}
		return out
	}

	tbl := "pgrollback_shape_" + time.Now().Format("150405")
	exec(`CREATE TABLE ` + tbl + ` (id bigserial PRIMARY KEY, n int4, d date DEFAULT '2026-12-09')`)

	if r := exec(`INSERT INTO ` + tbl + ` (n) VALUES (1), (2)`); r.CommandTag.String() != "INSERT 0 2" {
		t.Errorf("INSERT tag: got %q, want \"INSERT 0 2\"", r.CommandTag.String())
	}
	if got := names(exec(`SELECT count(*) FROM ` + tbl)); len(got) != 1 || got[0] != "count" {
		t.Errorf("SELECT count(*): columns %v, want [count]", got)
	}
	if got := names(exec(`SELECT n FROM ` + tbl + ` LIMIT 1`)); len(got) != 1 || got[0] != "n" {
		t.Errorf("SELECT n: columns %v, want [n]", got)
	}
	// Laravel insertGetId reads the RETURNING column by name.
	if r := exec(`INSERT INTO ` + tbl + ` (n) VALUES (3) RETURNING "id"`); len(r.Rows) != 1 || names(r)[0] != "id" {
		t.Errorf(`RETURNING "id": columns %v, rows %d, want [id] and 1 row`, names(r), len(r.Rows))
	}
	r := exec(`INSERT INTO ` + tbl + ` (n) VALUES (4) RETURNING *`)
	if got := names(r); len(r.Rows) != 1 || len(got) != 3 || got[0] != "id" || got[1] != "n" {
		t.Errorf("RETURNING *: columns %v, rows %d, want [id n d] and 1 row", got, len(r.Rows))
	} else if string(r.Rows[0][1]) != "4" {
		t.Errorf("RETURNING *: n = %q, want \"4\"", r.Rows[0][1])
	}
	if r.CommandTag.String() != "INSERT 0 1" {
		t.Errorf("RETURNING tag: got %q, want \"INSERT 0 1\"", r.CommandTag.String())
	}
	r = exec(`UPDATE ` + tbl + ` SET n = n RETURNING id, n, d`)
	if r.CommandTag.String() != "UPDATE 4" {
		t.Errorf("UPDATE RETURNING tag: got %q, want \"UPDATE 4\"", r.CommandTag.String())
	}
	wantOIDs := []uint32{pgtype.Int8OID, pgtype.Int4OID, pgtype.DateOID}
	for i, f := range r.FieldDescriptions {
		if f.DataTypeOID != wantOIDs[i] {
			t.Errorf("RETURNING id, n, d: column %s has type OID %d, want %d", f.Name, f.DataTypeOID, wantOIDs[i])
		}
	}

	_, err = conn.Exec(ctx, `SELECT $1`).ReadAll()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "42P02" {
		t.Errorf("SELECT $1: got %v, want PostgreSQL's 42P02 (there is no parameter $1)", err)
	}
}
