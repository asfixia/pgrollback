package proxy

import (
	"os"
	"testing"

	"github.com/asfixia/pgrollback/internal/config"
	"github.com/asfixia/pgrollback/internal/testutil"
)

func TestMain(m *testing.M) {
	stopPostgres := testutil.StartTestPostgres()
	code := m.Run()
	stopPostgres()
	os.Exit(code)
}

// testConfig loads the config of the throwaway test database, skipping t when there is none.
func testConfig(t *testing.T) *config.Config {
	t.Helper()
	path := testutil.RequireTestConfigFile(t)
	cfg, err := config.LoadConfig(path)
	if err != nil {
		t.Fatalf("load test config %s: %v", path, err)
	}
	return cfg
}
