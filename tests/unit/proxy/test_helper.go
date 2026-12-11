package tstproxy

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/asfixia/pgrollback/internal/config"
	"github.com/asfixia/pgrollback/internal/proxy"
	"github.com/asfixia/pgrollback/internal/testutil"
	sqlpkg "github.com/asfixia/pgrollback/pkg/sql"

	"github.com/jackc/pgx/v5"
)

// getConfigForProxyTest loads the config of the throwaway test database. Skips the test if there is none.
func getConfigForProxyTest(t *testing.T) *config.Config {
	t.Helper()
	configPath := testutil.RequireTestConfigFile(t)
	cfg, err := config.LoadConfig(configPath)
	if err != nil {
		t.Fatalf("Failed to load test config %s: %v", configPath, err)
	}
	return cfg
}

// openDBToProxy opens a database connection to the proxy at host:port with the given applicationName.
func openDBToProxy(t *testing.T, host string, port int, cfg *config.Config, applicationName string) *sql.DB {
	t.Helper()
	dsn := buildDSN(host, port, cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password, applicationName)
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("Failed to open connection to proxy: %v", err)
	}
	pingWithTimeout(t, db, 20*time.Second)
	return db
}

// connectToProxyForTest starts a dedicated proxy for the test, connects with application_name = "pgrollback_"+testID,
// and returns (db, ctx, cleanup). Cleanup closes the client first then stops the server to avoid shutdown deadlock.
func connectToProxyForTest(t *testing.T, testID string) (*sql.DB, context.Context, func()) {
	t.Helper()
	cfg := getConfigForProxyTest(t)
	if cfg == nil {
		return nil, nil, func() {}
	}
	proxyServer := proxy.NewServer(
		cfg.Postgres.Host,
		cfg.Postgres.Port,
		cfg.Postgres.Database,
		cfg.Postgres.User,
		cfg.Postgres.Password,
		cfg.Proxy.Timeout,
		cfg.Postgres.SessionTimeout.Duration,
		0,
		cfg.Proxy.ListenHost,
		0, // dynamic port to avoid conflicts
		false,
	)
	if err := proxyServer.StartError(); err != nil {
		t.Fatalf("Failed to start proxy server: %v", err)
	}
	db := openDBToProxy(t, proxyServer.ListenHost(), proxyServer.ListenPort(), cfg, "pgrollback_"+testID)
	if db == nil {
		return nil, nil, func() {}
	}
	ctx, cancel := context.WithTimeout(context.Background(), getOrDefault(proxy.ConnectionTimeout, 15*time.Second)*300)
	cleanup := func() {
		cancel()
		db.Close()
		stopProxyServer(proxyServer)
	}
	return db, ctx, cleanup
}

// connectToProxyForTestWithAppName starts a dedicated proxy and connects with the given application_name.
func connectToProxyForTestWithAppName(t *testing.T, applicationName string) (*sql.DB, context.Context, func()) {
	t.Helper()
	cfg := getConfigForProxyTest(t)
	if cfg == nil {
		return nil, nil, func() {}
	}
	proxyServer := proxy.NewServer(
		cfg.Postgres.Host,
		cfg.Postgres.Port,
		cfg.Postgres.Database,
		cfg.Postgres.User,
		cfg.Postgres.Password,
		cfg.Proxy.Timeout,
		cfg.Postgres.SessionTimeout.Duration,
		0,
		cfg.Proxy.ListenHost,
		0, // dynamic port
		false,
	)
	if err := proxyServer.StartError(); err != nil {
		t.Fatalf("Failed to start proxy server: %v", err)
	}
	db := openDBToProxy(t, proxyServer.ListenHost(), proxyServer.ListenPort(), cfg, applicationName)
	if db == nil {
		return nil, nil, func() {}
	}
	ctx, cancel := context.WithTimeout(context.Background(), getOrDefault(proxy.ConnectionTimeout, 15*time.Second)*300)
	cleanup := func() {
		cancel()
		db.Close()
		stopProxyServer(proxyServer)
	}
	return db, ctx, cleanup
}

// connectToProxyForTestWithServer is like connectToProxyForTest but also returns the proxy server (e.g. for GetSession checks).
func connectToProxyForTestWithServer(t *testing.T, testID string) (*sql.DB, context.Context, *proxy.Server, func()) {
	t.Helper()
	cfg := getConfigForProxyTest(t)
	if cfg == nil {
		return nil, nil, nil, func() {}
	}
	proxyServer := proxy.NewServer(
		cfg.Postgres.Host,
		cfg.Postgres.Port,
		cfg.Postgres.Database,
		cfg.Postgres.User,
		cfg.Postgres.Password,
		cfg.Proxy.Timeout,
		cfg.Postgres.SessionTimeout.Duration,
		0,
		cfg.Proxy.ListenHost,
		0,
		false,
	)
	if err := proxyServer.StartError(); err != nil {
		t.Fatalf("Failed to start proxy server: %v", err)
	}
	db := openDBToProxy(t, proxyServer.ListenHost(), proxyServer.ListenPort(), cfg, "pgrollback-"+testID)
	if db == nil {
		return nil, nil, nil, func() {}
	}
	ctx, cancel := context.WithTimeout(context.Background(), getOrDefault(proxy.ConnectionTimeout, 15*time.Second)*300)
	cleanup := func() {
		cancel()
		db.Close()
		stopProxyServer(proxyServer)
	}
	return db, ctx, proxyServer, cleanup
}

// connectToProxyForTestWithAppNameAndServer is like connectToProxyForTestWithAppName but also returns the proxy server.
func connectToProxyForTestWithAppNameAndServer(t *testing.T, applicationName string) (*sql.DB, context.Context, *proxy.Server, func()) {
	t.Helper()
	cfg := getConfigForProxyTest(t)
	if cfg == nil {
		return nil, nil, nil, func() {}
	}
	proxyServer := proxy.NewServer(
		cfg.Postgres.Host,
		cfg.Postgres.Port,
		cfg.Postgres.Database,
		cfg.Postgres.User,
		cfg.Postgres.Password,
		cfg.Proxy.Timeout,
		cfg.Postgres.SessionTimeout.Duration,
		0,
		cfg.Proxy.ListenHost,
		0,
		false,
	)
	if err := proxyServer.StartError(); err != nil {
		t.Fatalf("Failed to start proxy server: %v", err)
	}
	db := openDBToProxy(t, proxyServer.ListenHost(), proxyServer.ListenPort(), cfg, applicationName)
	if db == nil {
		return nil, nil, nil, func() {}
	}
	ctx, cancel := context.WithTimeout(context.Background(), getOrDefault(proxy.ConnectionTimeout, 15*time.Second)*300)
	cleanup := func() {
		cancel()
		db.Close()
		stopProxyServer(proxyServer)
	}
	return db, ctx, proxyServer, cleanup
}

// newPgRollbackFromConfig creates a PgRollback for the throwaway test database, skipping t when there is none.
func newPgRollbackFromConfig(t *testing.T) *proxy.PgRollback {
	t.Helper()
	testutil.RequireTestConfigFile(t)
	return proxy.NewPgRollbackFromConfigForTesting()
}

func newTestSession(pgrollback *proxy.PgRollback) *proxy.TestSession {
	return proxy.NewTestSessionForTesting(pgrollback)
}

func newTestSessionWithLevel(pgrollback *proxy.PgRollback, testID string) *proxy.TestSession {
	return proxy.NewTestSessionWithLevel(pgrollback, testID)
}

func contains(s, substr string) bool {
	if len(substr) == 0 {
		return true
	}
	if len(s) < len(substr) {
		return false
	}
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func buildDSN(host string, port int, database, user, password, applicationName string) string {
	dsn := "host=" + host + " port=" + strconv.Itoa(port) + " database=" + database + " user=" + user
	if password != "" {
		dsn += " password=" + password
	}
	if applicationName != "" {
		dsn += " application_name=" + applicationName
	}
	// Match integration tests: avoid SSL negotiation (startTLS) on local Postgres; without this,
	// PingContext can hang past its deadline on some Windows setups while upgrading to TLS.
	dsn += " sslmode=disable"
	return dsn
}

func getOrDefault(value time.Duration, defaultValue time.Duration) time.Duration {
	if value <= 0 {
		return defaultValue
	}
	return value
}

func coalesce(value string, defaultValue string) string {
	if value == "" {
		return defaultValue
	}
	return value
}

func isPortInUse(host string, port int) bool {
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(host, strconv.Itoa(port)), 100*time.Millisecond)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

func ensurePortIsAvailable(t *testing.T, host string, port int) {
	if isPortInUse(host, port) {
		t.Fatalf("Port %s:%d is already in use", host, port)
	}
}

func waitForProxyServerToListen(t *testing.T, host string, port int) {
	maxAttempts := 20
	for i := 0; i < maxAttempts; i++ {
		if isPortInUse(host, port) {
			return
		}
		time.Sleep(100 * time.Millisecond)
		if i == maxAttempts-1 {
			t.Fatalf("Proxy server is not listening on %s:%d", host, port)
		}
	}
}

func stopProxyServer(proxyServer *proxy.Server) {
	if proxyServer != nil {
		proxyServer.Stop()
		// Aguarda um pouco para garantir que a porta seja liberada
		time.Sleep(200 * time.Millisecond)
	}
}

// pingWithTimeout executa um ping na conexão com timeout especificado.
// Falha o teste se o ping não for bem-sucedido.
func pingWithTimeout(t *testing.T, db *sql.DB, timeout time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		t.Fatalf("Failed to ping database connection: %v", err)
	}
}

// QueryContextLastResult runs all statements in the query (multi-statement Exec)
// and returns the last result set only. The last result may have zero or more rows.
// It does not detect "last with results" — it runs all commands and returns the last result.
func QueryContextLastResult(t *testing.T, db *sql.DB, ctx context.Context, query string) (*sql.Rows, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get connection: %w", err)
	}
	if conn == nil {
		// Some drivers/pool states can return (nil, nil); treat as failure so callers get a clear error.
		return nil, fmt.Errorf("driver returned nil connection with no error (conn == nil, err == nil); proxy may not be responding")
	}
	canCloseConn := true
	defer func() {
		if conn != nil && canCloseConn {
			conn.Close()
		}
	}()

	var pgxConn *pgx.Conn
	err = conn.Raw(func(driverConn interface{}) error {
		type pgxDriverConn interface {
			Conn() *pgx.Conn
		}
		if stdlibConn, ok := driverConn.(pgxDriverConn); ok {
			pgxConn = stdlibConn.Conn()
			return nil
		}
		return fmt.Errorf("unable to extract pgx connection from driver")
	})
	if err != nil {
		return nil, fmt.Errorf("failed to extract pgx connection: %w", err)
	}

	// Run all commands once (side effects apply)
	pgConn := pgxConn.PgConn()
	mrr := pgConn.Exec(ctx, query)
	defer mrr.Close()

	// Consume all result sets so the protocol is in a consistent state
	for mrr.NextResult() {
		rr := mrr.ResultReader()
		if rr != nil {
			_, _ = rr.Close()
		}
	}
	if err := mrr.Close(); err != nil {
		return nil, fmt.Errorf("error processing multiple command results: %w", err)
	}

	// Last result = last statement in the query; run only it to get its result (empty or not)
	commands := sqlpkg.SplitCommandsFallback(query)
	if len(commands) == 0 {
		return nil, fmt.Errorf("query has no commands")
	}
	lastCmd := commands[len(commands)-1]
	rows, err := conn.QueryContext(ctx, lastCmd)
	if err != nil {
		return nil, err
	}
	canCloseConn = false
	return rows, nil
}

//// ExecuteMultipleStatements executa múltiplas declarações SQL usando Exec
//// e retorna apenas o número de linhas do último SELECT que retorna resultados.
//// Esta função processa todos os result sets mas retorna apenas o último que tem linhas,
//// que é o comportamento esperado quando usando Exec com múltiplas declarações.
//func ExecuteMultipleStatements(t *testing.T, db *sql.DB, ctx context.Context, query string) int {
//	rows, err := QueryContextLastResult(t, db, ctx, query)
//	if err != nil {
//		t.Fatalf("Failed to execute multiple statements: %v", err)
//	}
//	defer rows.Close()
//
//	rowCount := 0
//	for rows.Next() {
//		rowCount++
//	}
//
//	if err := rows.Err(); err != nil {
//		t.Fatalf("Error iterating rows: %v", err)
//	}
//
//	return rowCount
//}
