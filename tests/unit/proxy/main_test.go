package tstproxy

import (
	"os"
	"testing"

	"github.com/asfixia/pgrollback/internal/testutil"
	"github.com/asfixia/pgrollback/pkg/logger"
)

// TestMain runs the package against a throwaway PostgreSQL container; tests start their own proxy in front of it.
func TestMain(m *testing.M) {
	stopPostgres := testutil.StartTestPostgres()
	// With go test -v (or GO_TEST_VERBOSE=1), enable DEBUG so pkg/logger lines print
	// (e.g. [PROXY-ML] in message_loop.go).
	if testutil.IsTestVerbose() {
		logger.SetDefaultLevel(logger.DEBUG)
	}
	code := m.Run()
	stopPostgres()
	os.Exit(code)
}
