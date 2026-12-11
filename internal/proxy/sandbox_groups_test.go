package proxy

import (
	"testing"

	"github.com/asfixia/pgrollback/internal/config"
)

func withSandboxGroups(t *testing.T, groups []config.SandboxGroup) {
	t.Helper()
	config.Init()
	prev, had := config.GetCfgIfSet()
	cfg := &config.Config{SandboxGroups: groups}
	if had {
		c := *prev
		c.SandboxGroups = groups
		cfg = &c
	}
	config.SetConfig(cfg)
	t.Cleanup(func() {
		if had {
			config.SetConfig(prev)
		} else {
			config.SetConfig(nil)
		}
	})
}

func TestSandboxForStartupGroups(t *testing.T) {
	withSandboxGroups(t, []config.SandboxGroup{
		{Name: "first", Pattern: "^tool A", Enabled: true},
		{Name: "off", Pattern: "^tool", Enabled: false},
		{Name: "second", Pattern: "^tool", Enabled: true},
		{Name: "pgadmin", Pattern: `^pgAdmin \d+ - `, Enabled: true},
	})
	cases := []struct{ app, want string }{
		{"pgAdmin 4 - DB:cit", "pgadmin"},
		{"pgAdmin 4 - CONN:70828", "pgadmin"},
		{"tool A one", "first"}, // first enabled match wins
		{"tool B", "second"},    // disabled rules are skipped
		{"parque-cafeeiro", "parque-cafeeiro"},
		{"pgrollback-tool A", "tool A"}, // an explicit test id is never grouped
		{"", "default"},
		{"default", "default"},
	}
	for _, c := range cases {
		got, display := sandboxForStartup(map[string]string{"application_name": c.app})
		if got != c.want {
			t.Errorf("%q -> sandbox %q, want %q", c.app, got, c.want)
		}
		if c.app != "" && c.app != "default" && got == "pgadmin" && display != c.app {
			t.Errorf("%q: display %q must keep the real application_name", c.app, display)
		}
	}
}

func TestGroupSandboxNamesAreShared(t *testing.T) {
	withSandboxGroups(t, []config.SandboxGroup{
		{Name: "pgadmin", Pattern: "^p", Enabled: true},
		{Name: "dbeaver", Pattern: "^d", Enabled: false},
	})
	page := NewHistoryLog(10, nil, []string{"default"}).Since("", 0, 0)
	if len(page.SharedSessions) != 2 || page.SharedSessions[1] != "pgadmin" {
		t.Errorf("shared = %v, want [default pgadmin]", page.SharedSessions)
	}
}
