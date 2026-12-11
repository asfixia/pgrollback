package tstproxy

import (
	"context"
	"testing"
	"time"

	"github.com/asfixia/pgrollback/internal/config"

	"github.com/jackc/pgx/v5/pgconn"
)

// pgAdmin reads a table in View Data (one connection) and drops it from the object tree (another
// connection, another application_name). As separate sandboxes the DROP waited forever on the lock
// the never-ending View Data transaction holds; grouped, both run in one sandbox, so each window
// sees the other's table and the DROP does not wait on the SELECT.
func TestPgAdminWindowsShareOneSandbox(t *testing.T) {
	cfg := getConfigForProxyTest(t)
	if cfg == nil {
		t.SkipNow()
	}
	if !isPostgreSQLAvailable(t, cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password) {
		t.Skipf("PostgreSQL is not available at %s:%d", cfg.Postgres.Host, cfg.Postgres.Port)
	}
	config.Init()
	prev, had := config.GetCfgIfSet()
	withGroups := *cfg
	withGroups.SandboxGroups = []config.SandboxGroup{{Name: "test_group_pgadmin_tools", Pattern: `^pgAdmin \d+ - `, Enabled: true}}
	config.SetConfig(&withGroups)
	t.Cleanup(func() {
		if had {
			config.SetConfig(prev)
		} else {
			config.SetConfig(nil)
		}
	})

	_, _, server, cleanup := connectToProxyForTestWithServer(t, "test_group_pgadmin")
	t.Cleanup(cleanup)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	open := func(app string) *pgconn.PgConn {
		// buildDSN does not quote: "pgAdmin 4 - DB:cit" would arrive as "pgAdmin".
		dsn := buildDSN(server.ListenHost(), server.ListenPort(), cfg.Postgres.Database, cfg.Postgres.User, cfg.Postgres.Password, "") + " application_name='" + app + "'"
		c, err := pgconn.Connect(ctx, dsn)
		if err != nil {
			t.Fatalf("connect %q: %v", app, err)
		}
		t.Cleanup(func() { c.Close(context.Background()) })
		return c
	}
	tree := open("pgAdmin 4 - DB:cit")
	viewData := open("pgAdmin 4 - CONN:70828")

	if _, err := tree.Exec(ctx, `CREATE TABLE group_lock_t (id int)`).ReadAll(); err != nil {
		t.Fatal(err)
	}
	if _, err := viewData.Exec(ctx, `SELECT * FROM group_lock_t LIMIT 100`).ReadAll(); err != nil {
		t.Fatalf("the other window must see the table of the same sandbox: %v", err)
	}
	dropCtx, dropCancel := context.WithTimeout(ctx, 5*time.Second)
	defer dropCancel()
	if _, err := tree.Exec(dropCtx, `DROP TABLE group_lock_t`).ReadAll(); err != nil {
		t.Fatalf("DROP after a SELECT from another pgAdmin window: %v", err)
	}
	for _, app := range []string{"pgAdmin 4 - DB:cit", "pgAdmin 4 - CONN:70828"} {
		if server.PgRollback.GetSession(app) != nil {
			t.Errorf("%q got its own sandbox", app)
		}
	}
	if server.PgRollback.GetSession("test_group_pgadmin_tools") == nil {
		t.Error("the windows must use the group's sandbox")
	}
}
