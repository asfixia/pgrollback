package proxy

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// pgxExecer é a menor interface necessária para aplicar o guard via savepoint
// (compatível com pgx.Tx e pgx.Conn).
type pgxQueryer interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

type guardedRows struct {
	pgx.Rows
	results   *pgconn.MultiResultReader // the simple Query behind Rows; nil when Rows came from pgx
	ctx       context.Context
	tx        pgxQueryer
	savePoint pgx.Tx
	closed    bool
	release   func() // unlocks the session once the connection is free again; nil when not locked
}

func (r *guardedRows) Close() {
	if r.closed {
		return
	}
	r.closed = true
	if r.release != nil {
		defer r.release()
	}

	r.Rows.Close()
	err := r.Rows.Err()
	if r.results != nil {
		// Reads up to ReadyForQuery, which frees the connection.
		if closeErr := r.results.Close(); err == nil {
			err = closeErr
		}
	}

	if err != nil {
		if guardErr := r.savePoint.Rollback(r.ctx); guardErr != nil {
			log.Printf("[PROXY] FATAL: Falha ao reverter savepoint após erro em rows: %v", guardErr)
		}
		return
	}

	if releaseErr := r.savePoint.Commit(r.ctx); releaseErr != nil {
		log.Printf("[PROXY] Aviso: Falha ao liberar savepoint de guarda: %v", releaseErr)
	}
}

func SafeQuery(
	ctx context.Context,
	tx *realSessionDB,
	query string,
	args ...any,
) (pgx.Rows, error) {

	savePoint, err := tx.tx.Begin(ctx)
	if err != nil {
		return nil, clientErrorf(msgGuardStart, err, query)
	}

	rows, err := savePoint.Query(ctx, query, args...)
	if err != nil {
		savePoint.Rollback(ctx)
		log.Printf("[PROXY] Erro na execução (revertendo guarda): %v", err)
		return nil, clientErrorf(msgQueryFailed, err)
	}
	savePoint.Commit(ctx)

	// Wrap rows so savepoint is finalized on Close()
	return &guardedRows{
		Rows:      rows,
		ctx:       ctx,
		tx:        tx,
		savePoint: savePoint,
	}, nil
}

func releaseSavepoint(ctx context.Context, tx pgxQueryer, savepointName string) error {
	_, err := tx.Exec(ctx, "RELEASE SAVEPOINT "+savepointName)
	return err
}

func newGuardSavepointName() string {
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	return fmt.Sprintf("pgrollback_exec_guard_%v", r.Int31())
}
