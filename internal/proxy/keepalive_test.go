package proxy

import (
	"context"
	"testing"
	"time"

	"pgrollback/internal/config"
	"pgrollback/internal/testutil"
)

func newPgRollbackWithTimeouts(t *testing.T, sessionTimeout, keepalive time.Duration) *PgRollback {
	t.Helper()
	cfg, err := config.LoadConfig(testutil.ConfigPath())
	if err != nil {
		t.Skipf("config not available: %v", err)
	}
	return NewPgRollback(cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password,
		cfg.Proxy.Timeout, sessionTimeout, keepalive)
}

// A sandbox is one open transaction, and PostgreSQL ends a connection that sits idle in a
// transaction longer than idle_in_transaction_session_timeout (= session_timeout): the keepalive
// is what keeps a paused sandbox, and its data, alive.
func TestKeepaliveKeepsIdleSandboxAlive(t *testing.T) {
	p := newPgRollbackWithTimeouts(t, 2*time.Second, 300*time.Millisecond)
	p.mu.Lock()
	session, err := p.createNewSessionLocked("test_keepalive_idle")
	p.mu.Unlock()
	if err != nil {
		t.Skipf("PostgreSQL not available: %v", err)
	}
	defer session.DB.close(context.Background())

	ctx := context.Background()
	if _, err := session.DB.tx.Exec(ctx, `CREATE TEMP TABLE keepalive_probe (id int); INSERT INTO keepalive_probe VALUES (1)`); err != nil {
		t.Fatalf("setup: %v", err)
	}
	time.Sleep(3500 * time.Millisecond)

	var n int
	if err := session.DB.tx.QueryRow(ctx, `SELECT count(*) FROM keepalive_probe`).Scan(&n); err != nil {
		t.Fatalf("sandbox ended while idle: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected the row written before the pause, got %d", n)
	}
}

// close() must not wait on a keepalive tick that is itself waiting for the session lock.
func TestCloseDoesNotDeadlockWithKeepaliveTick(t *testing.T) {
	p := newPgRollbackWithTimeouts(t, time.Minute, 0)
	p.mu.Lock()
	session, err := p.createNewSessionLocked("test_keepalive_close")
	p.mu.Unlock()
	if err != nil {
		t.Skipf("PostgreSQL not available: %v", err)
	}
	d := session.DB
	d.startKeepalive(30 * time.Millisecond)

	// A query in progress holds the session lock; close() queues for it, then a tick queues behind close().
	d.mu.Lock()
	closed := make(chan struct{})
	go func() {
		_ = d.close(context.Background())
		close(closed)
	}()
	time.Sleep(80 * time.Millisecond)
	d.mu.Unlock()

	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatalf("close() deadlocked with the keepalive goroutine")
	}
}
