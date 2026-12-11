package proxy

import (
	"time"

	"github.com/asfixia/pgrollback/internal/config"
	"github.com/asfixia/pgrollback/internal/testutil"
)

// logIfVerbose é um wrapper para testutil.LogIfVerbose para manter compatibilidade
// dentro do pacote proxy
func logIfVerbose(format string, args ...interface{}) {
	testutil.LogIfVerbose(format, args...)
}

// newPgRollbackFromConfig creates a PgRollback for the throwaway test database started by
// testutil.StartTestPostgres. Returns nil when there is none, never a default or shared server.
func newPgRollbackFromConfig() *PgRollback {
	configPath, err := testutil.TestConfigFile()
	if err != nil {
		logIfVerbose("No test database: %v", err)
		return nil
	}
	cfg, err := config.LoadConfig(configPath)
	if err != nil {
		logIfVerbose("Warning: Failed to load config from %s: %v", configPath, err)
		return nil
	}

	logIfVerbose("Loaded config from %s: host=%s, port=%d, database=%s, user=%s",
		configPath, cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.Database, cfg.Postgres.User)

	keepaliveInterval := time.Duration(0)
	if cfg.Proxy.KeepaliveInterval.Duration > 0 {
		keepaliveInterval = cfg.Proxy.KeepaliveInterval.Duration
	}
	return NewPgRollback(
		cfg.Postgres.Host,
		cfg.Postgres.Port,
		cfg.Postgres.Database,
		cfg.Postgres.User,
		cfg.Postgres.Password,
		cfg.Proxy.Timeout,
		cfg.Postgres.SessionTimeout.Duration,
		keepaliveInterval,
	)
}
