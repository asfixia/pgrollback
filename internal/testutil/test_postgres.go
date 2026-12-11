package testutil

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	testPostgresImage    = "postgres:16"
	testPostgresPassword = "postgres"
	testPostgresReadyIn  = 60 * time.Second
)

// testPostgresConfigYAML mirrors a normal pgrollback.yaml; only the backend port changes per run.
const testPostgresConfigYAML = `postgres:
  host: 127.0.0.1
  port: %d
  database: postgres
  user: postgres
  password: %s
  session_timeout: 900s
proxy:
  listen_host: localhost
  timeout: 60s
  keepalive_interval: 300s
logging:
  level: info
  file: ""
test:
  schema: public
  context_timeout: 10s
  query_timeout: 5s
  ping_timeout: 3s
`

var testPostgres struct {
	configFile string
	err        error
}

// StartTestPostgres starts a throwaway PostgreSQL container for this test binary and writes a
// config file pointing at it (see TestConfigFile). Call it from TestMain and call the returned
// function after m.Run to remove the container. Without Docker it records why, and the database
// tests skip.
//
// Tests must never reach a shared server, so config/pgrollback.yaml is not read and the
// POSTGRES_*, PGROLLBACK_* and libpq PG* variables (which config.LoadConfig and pgx would apply
// on top of the file) are removed from this process.
func StartTestPostgres() (stop func()) {
	clearPostgresEnv()
	id, err := docker("run", "-d", "--rm", "--label", "pgrollback-test",
		"-e", "POSTGRES_PASSWORD="+testPostgresPassword, "-p", "127.0.0.1::5432", testPostgresImage)
	if err != nil {
		testPostgres.err = fmt.Errorf("database tests need Docker to start a throwaway %s container: %w", testPostgresImage, err)
		fmt.Fprintf(os.Stderr, "testutil: %v; skipping them\n", testPostgres.err)
		return func() {}
	}
	if testPostgres.configFile, testPostgres.err = setupTestPostgres(id); testPostgres.err != nil {
		fmt.Fprintf(os.Stderr, "testutil: throwaway PostgreSQL container %.12s: %v\n", id, testPostgres.err)
	}
	return func() {
		_, _ = docker("rm", "-f", id)
		if testPostgres.configFile != "" {
			os.RemoveAll(filepath.Dir(testPostgres.configFile))
		}
	}
}

// TestConfigFile returns the config file written by StartTestPostgres, or why there is none.
func TestConfigFile() (string, error) {
	if testPostgres.configFile == "" && testPostgres.err == nil {
		return "", errors.New("StartTestPostgres was not called from this package's TestMain")
	}
	return testPostgres.configFile, testPostgres.err
}

// RequireTestConfigFile returns TestConfigFile, skipping t when the throwaway database is unavailable.
func RequireTestConfigFile(t testing.TB) string {
	t.Helper()
	path, err := TestConfigFile()
	if err != nil {
		t.Skipf("Skipping - no throwaway PostgreSQL: %v", err)
	}
	return path
}

func setupTestPostgres(id string) (string, error) {
	mapped, err := docker("port", id, "5432/tcp")
	if err != nil {
		return "", err
	}
	_, portText, err := net.SplitHostPort(strings.TrimSpace(strings.SplitN(mapped, "\n", 2)[0]))
	if err != nil {
		return "", fmt.Errorf("docker port %q: %w", mapped, err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		return "", fmt.Errorf("docker port %q: %w", mapped, err)
	}
	if err := waitForPostgres(port); err != nil {
		return "", err
	}
	dir, err := os.MkdirTemp("", "pgrollback-test-")
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, "pgrollback.yaml")
	if err := os.WriteFile(path, []byte(fmt.Sprintf(testPostgresConfigYAML, port, testPostgresPassword)), 0o600); err != nil {
		return "", err
	}
	fmt.Fprintf(os.Stderr, "testutil: throwaway PostgreSQL container %.12s at 127.0.0.1:%d\n", id, port)
	return path, nil
}

// waitForPostgres polls over TCP: the image's init phase listens only on its Unix socket, so the
// first successful TCP login is the final server.
func waitForPostgres(port int) error {
	dsn := fmt.Sprintf("host=127.0.0.1 port=%d user=postgres password=%s dbname=postgres sslmode=disable connect_timeout=2", port, testPostgresPassword)
	deadline := time.Now().Add(testPostgresReadyIn)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		conn, err := pgx.Connect(ctx, dsn)
		if err == nil {
			err = conn.Ping(ctx)
			conn.Close(ctx)
		}
		cancel()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("not ready after %s: %w", testPostgresReadyIn, err)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func clearPostgresEnv() {
	for _, kv := range os.Environ() {
		key, _, _ := strings.Cut(kv, "=")
		upper := strings.ToUpper(key)
		if strings.HasPrefix(upper, "PG") || strings.HasPrefix(upper, "POSTGRES_") {
			os.Unsetenv(key)
		}
	}
}

func docker(args ...string) (string, error) {
	out, err := exec.Command("docker", args...).Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && len(exitErr.Stderr) > 0 {
			return "", fmt.Errorf("docker %s: %s", args[0], strings.TrimSpace(string(exitErr.Stderr)))
		}
		return "", fmt.Errorf("docker %s: %w", args[0], err)
	}
	return strings.TrimSpace(string(out)), nil
}
