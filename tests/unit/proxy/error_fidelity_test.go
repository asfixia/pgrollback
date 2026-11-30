package tstproxy

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// An error PostgreSQL raises after some rows were sent must reach the client (it used to be
// reported as success with the partial rows), and the sandbox must survive it.
func TestErrorAfterSomeRowsReachesClient(t *testing.T) {
	c := connectRaw(t, "test_error_after_rows")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	results, err := c.Exec(ctx, `SELECT 10 / (g - 3) FROM generate_series(1, 5) g`).ReadAll()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "22012" {
		t.Fatalf("err = %v (results %+v), want division_by_zero (22012)", err, results)
	}
	if _, err := c.Exec(ctx, `SELECT 1`).ReadAll(); err != nil {
		t.Fatalf("sandbox unusable after the error: %v", err)
	}
}

// Drivers decide on the SQLSTATE (Laravel maps 23505 to UniqueConstraintViolationException), so
// PostgreSQL errors keep their code and fields in both protocols instead of a generic XX000.
func TestPostgresErrorKeepsSQLState(t *testing.T) {
	c := connectRaw(t, "test_error_sqlstate")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if _, err := c.Exec(ctx, `CREATE TEMP TABLE uniq_t (id int PRIMARY KEY)`).ReadAll(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, `INSERT INTO uniq_t VALUES (1)`).ReadAll(); err != nil {
		t.Fatal(err)
	}
	check := func(name string, err error) {
		t.Helper()
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23505" || pgErr.ConstraintName != "uniq_t_pkey" || pgErr.TableName != "uniq_t" {
			t.Errorf("%s: err = %#v, want unique_violation (23505) on uniq_t_pkey", name, err)
		}
	}
	_, err := c.Exec(ctx, `INSERT INTO uniq_t VALUES (1)`).ReadAll()
	check("simple query", err)
	if _, err := c.Prepare(ctx, "ins", `INSERT INTO uniq_t VALUES ($1)`, nil); err != nil {
		t.Fatal(err)
	}
	check("extended query", c.ExecPrepared(ctx, "ins", [][]byte{[]byte("1")}, nil, nil).Read().Err)
}
