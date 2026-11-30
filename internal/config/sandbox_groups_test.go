package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNormalizeSandboxGroupsKeepsChoicesAndAddsNewBuiltins(t *testing.T) {
	got := normalizeSandboxGroups([]SandboxGroup{
		// A file saved by an older version: pgadmin switched off with an outdated pattern, no dbeaver.
		{Name: "pgadmin", Pattern: "^old", Enabled: false, Builtin: true},
		{Name: "mine", Pattern: "^my-tool", Enabled: true},
	})
	if got[0].Name != "mine" {
		t.Fatalf("custom rules must come first, got %+v", got)
	}
	byName := map[string]SandboxGroup{}
	for _, g := range got {
		byName[g.Name] = g
	}
	if g := byName["pgadmin"]; g.Enabled || g.Pattern != `^pgAdmin \d+ - ` {
		t.Errorf("pgadmin = %+v, want the saved choice (off) with the current pattern", g)
	}
	if g, ok := byName["dbeaver"]; !ok || !g.Enabled {
		t.Errorf("dbeaver missing from an old file must be added with its default (on), got %+v", g)
	}
	if len(got) != 1+len(BuiltinSandboxGroups()) {
		t.Errorf("got %d rules, want %d", len(got), 1+len(BuiltinSandboxGroups()))
	}
}

func TestSandboxGroupsFromFileAndValidation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pgrollback.yaml")
	if err := os.WriteFile(path, []byte("postgres:\n  host: h\n"), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.SandboxGroups) != len(BuiltinSandboxGroups()) {
		t.Errorf("a file without sandbox_groups gets the built-ins, got %+v", cfg.SandboxGroups)
	}

	bad := "postgres:\n  host: h\nsandbox_groups:\n  - {name: x, pattern: '(', enabled: true}\n"
	if err := os.WriteFile(path, []byte(bad), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(path); err == nil || !strings.Contains(err.Error(), "invalid pattern") {
		t.Errorf("invalid pattern: err = %v", err)
	}
	if err := validateSandboxGroups([]SandboxGroup{{Pattern: "^a"}}); err == nil {
		t.Error("a rule without a name must be refused")
	}
}
