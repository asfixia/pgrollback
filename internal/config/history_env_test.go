package config

import "testing"

func TestLoadFromEnv_HistorySettings(t *testing.T) {
	t.Setenv("PGROLLBACK_HISTORY_FILE", "logs/h.jsonl")
	t.Setenv("PGROLLBACK_SHARED_SESSIONS", " default, parque-cafeeiro ,,")
	c := &Config{}
	loadFromEnv(c)
	if c.History.File != "logs/h.jsonl" {
		t.Errorf("History.File = %q", c.History.File)
	}
	if len(c.History.SharedSessions) != 2 || c.History.SharedSessions[0] != "default" || c.History.SharedSessions[1] != "parque-cafeeiro" {
		t.Errorf("SharedSessions = %q", c.History.SharedSessions)
	}
}
