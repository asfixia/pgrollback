package proxy

import (
	"regexp"
	"slices"

	"github.com/asfixia/pgrollback/internal/config"
	"github.com/asfixia/pgrollback/pkg/protocol"
)

// sandboxForStartup returns the sandbox (testID) and display name of a new connection: the
// application_name rules of protocol.ParseApplicationIdentity, then the sandbox groups of the
// current config. "pgrollback-<id>" (tests) and the default sandbox are explicit choices, so the
// groups only gather plain tool names.
func sandboxForStartup(params map[string]string) (testID, appName string) {
	testID, appName = protocol.ParseApplicationIdentity(params)
	raw := params["application_name"]
	if raw == "" || raw == "default" || testID != raw {
		return testID, appName
	}
	if cfg, ok := currentConfig(); ok {
		if name, ok := matchSandboxGroup(cfg.SandboxGroups, raw); ok {
			testID = name
		}
	}
	return testID, appName
}

// matchSandboxGroup returns the sandbox of the first enabled group whose pattern matches appName.
// Patterns are compiled per connection: a handful of rules, and a config saved in the GUI applies
// to the next connection without any cache to invalidate.
func matchSandboxGroup(groups []config.SandboxGroup, appName string) (string, bool) {
	for _, g := range groups {
		if !g.Enabled {
			continue
		}
		re, err := regexp.Compile(g.Pattern)
		if err != nil {
			continue // validated on load and save; never route on a broken rule
		}
		if re.MatchString(appName) {
			return g.Name, true
		}
	}
	return "", false
}

// groupSandboxNames are the sandboxes of the enabled groups: like the configured shared sessions,
// they are used by people through a tool, not by tests.
func groupSandboxNames() []string {
	cfg, ok := currentConfig()
	if !ok {
		return nil
	}
	var names []string
	for _, g := range cfg.SandboxGroups {
		if g.Enabled && !slices.Contains(names, g.Name) {
			names = append(names, g.Name)
		}
	}
	return names
}

func currentConfig() (*config.Config, bool) {
	config.Init() // idempotent; unit tests build a server without loading a config
	return config.GetCfgIfSet()
}
