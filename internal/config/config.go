package config

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/asfixia/pgrollback/internal/testutil"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Postgres PostgresConfig `yaml:"postgres" json:"postgres"`
	Proxy    ProxyConfig    `yaml:"proxy" json:"proxy"`
	Logging  LoggingConfig  `yaml:"logging" json:"logging"`
	History  HistoryConfig  `yaml:"history" json:"history"`
	Test     TestConfig     `yaml:"test" json:"test"`
	// SandboxGroups put the connections of one tool in one sandbox: pgAdmin and DBeaver open a
	// connection per window, each with its own application_name, and as separate sandboxes they
	// neither see each other's changes nor get past each other's locks (a View Data SELECT keeps
	// the table locked until its sandbox ends, so a DROP from the tree waits forever).
	SandboxGroups []SandboxGroup `yaml:"sandbox_groups" json:"sandbox_groups"`
}

// SandboxGroup sends every connection whose application_name matches Pattern to the sandbox Name.
// Rules are tried in order; the first enabled match wins.
type SandboxGroup struct {
	Name    string `yaml:"name" json:"name"`
	Pattern string `yaml:"pattern" json:"pattern"` // Go regexp on application_name
	Enabled bool   `yaml:"enabled" json:"enabled"`
	// Builtin rules come from BuiltinSandboxGroups: a config file only switches them on or off.
	Builtin bool `yaml:"builtin,omitempty" json:"builtin,omitempty"`
}

// BuiltinSandboxGroups are the tools known to open several connections with different names.
func BuiltinSandboxGroups() []SandboxGroup {
	return []SandboxGroup{
		// "pgAdmin 4 - DB:cit" (object tree), "pgAdmin 4 - CONN:70828" (Query Tool, View Data)
		{Name: "pgadmin", Pattern: `^pgAdmin \d+ - `, Enabled: true, Builtin: true},
		// "DBeaver 24.1.0 - Main <conn>", "DBeaver 24.1.0 - Metadata <conn>", "DBeaver 24.1.0 - SQLEditor <script>"
		{Name: "dbeaver", Pattern: `^DBeaver \d`, Enabled: true, Builtin: true},
		// "DataGrip 2024.1.2"
		{Name: "datagrip", Pattern: `^DataGrip \d`, Enabled: false, Builtin: true},
	}
}

// normalizeSandboxGroups keeps the custom rules first (a rule written for one connection is
// more specific than a tool-wide one), then every built-in with the pattern of this version and
// the on/off choice saved in the file, so a file saved before a built-in existed still gets it.
func normalizeSandboxGroups(groups []SandboxGroup) []SandboxGroup {
	saved := map[string]bool{}
	var out []SandboxGroup
	for _, g := range groups {
		if g.Builtin {
			saved[g.Name] = g.Enabled
			continue
		}
		out = append(out, g)
	}
	for _, b := range BuiltinSandboxGroups() {
		if enabled, ok := saved[b.Name]; ok {
			b.Enabled = enabled
		}
		out = append(out, b)
	}
	return out
}

func validateSandboxGroups(groups []SandboxGroup) error {
	for _, g := range groups {
		if strings.TrimSpace(g.Name) == "" {
			return fmt.Errorf("sandbox group with pattern %q has no name", g.Pattern)
		}
		if g.Pattern == "" {
			return fmt.Errorf("sandbox group %q has no pattern", g.Name)
		}
		if _, err := regexp.Compile(g.Pattern); err != nil {
			return fmt.Errorf("sandbox group %q: invalid pattern: %w", g.Name, err)
		}
	}
	return nil
}

type PostgresConfig struct {
	Host           string   `yaml:"host" json:"host"`
	Port           int      `yaml:"port" json:"port"`
	Database       string   `yaml:"database" json:"database"`
	User           string   `yaml:"user" json:"user"`
	Password       string   `yaml:"password" json:"password"`
	SessionTimeout Duration `yaml:"session_timeout" json:"session_timeout"` // Timeout de sessão PostgreSQL (idle_in_transaction_session_timeout)
}

type ProxyConfig struct {
	ListenHost        string        `yaml:"listen_host" json:"listen_host"`
	ListenPort        int           `yaml:"listen_port" json:"listen_port"`
	Timeout           time.Duration `yaml:"timeout" json:"timeout"`
	KeepaliveInterval Duration      `yaml:"keepalive_interval" json:"keepalive_interval"` // Intervalo de ping para manter conexão viva (ex.: em debugging)
	BeginWait         Duration      `yaml:"begin_wait" json:"begin_wait"`                 // How long a BEGIN waits for another connection's open transaction in the same sandbox; 0 = refuse at once
	Language          string        `yaml:"language" json:"language"`                     // Errors the proxy itself sends to clients: "en" or "pt"
}

// LocalAddress is "host:port" for reaching the proxy from this machine. A listen_host of 0.0.0.0 or ::
// means "every interface": it can be bound but not connected to by a browser, so it maps to the loopback.
func (p ProxyConfig) LocalAddress() string {
	host := strings.Trim(strings.TrimSpace(p.ListenHost), "[]")
	switch host {
	case "", "localhost":
		host = "localhost"
	case "0.0.0.0":
		host = "127.0.0.1"
	case "::":
		host = "::1"
	}
	return net.JoinHostPort(host, strconv.Itoa(p.ListenPort))
}

type LoggingConfig struct {
	Level string `yaml:"level" json:"level"`
	File  string `yaml:"file" json:"file"`
	// File and history.file roll over at MaxSizeMB, keeping MaxFiles old files (file.1 … file.N).
	MaxSizeMB int `yaml:"max_size_mb" json:"max_size_mb"`
	MaxFiles  int `yaml:"max_files" json:"max_files"`
}

// HistoryConfig is the query history behind /api/history and the GUI.
type HistoryConfig struct {
	RingSize int    `yaml:"ring_size" json:"ring_size"` // queries kept in memory across all sessions
	File     string `yaml:"file" json:"file"`           // JSONL copy of every finished query ("" = none)
	// SharedSessions are sandboxes used by people, not tests (e.g. the browser of the developer):
	// the GUI shows them apart from test sessions. "default" (no application_name) is always one.
	SharedSessions []string `yaml:"shared_sessions" json:"shared_sessions"`
}

// Duration é um tipo customizado para fazer parsing de time.Duration do YAML
type Duration struct {
	time.Duration
}

func (d *Duration) UnmarshalYAML(unmarshal func(interface{}) error) error {
	var s string
	if err := unmarshal(&s); err != nil {
		return err
	}
	dur, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	d.Duration = dur
	return nil
}

func (d Duration) MarshalYAML() (interface{}, error) {
	return d.Duration.String(), nil
}

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(d.Duration.String())
}

func (d *Duration) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	dur, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	d.Duration = dur
	return nil
}

type TestConfig struct {
	Schema         string   `yaml:"schema" json:"schema"`
	ContextTimeout Duration `yaml:"context_timeout" json:"context_timeout"` // Timeout para contexto principal dos testes
	QueryTimeout   Duration `yaml:"query_timeout" json:"query_timeout"`     // Timeout para execução de queries
	PingTimeout    Duration `yaml:"ping_timeout" json:"ping_timeout"`       // Timeout para ping
}

// LoadConfigResult contém o resultado do carregamento da configuração
type LoadConfigResult struct {
	Config     *Config
	ConfigPath string
}

// LoadConfig carrega a configuração do arquivo especificado ou busca automaticamente
// Se configPathUsed não for nil, será preenchido com o caminho do arquivo usado
func LoadConfig(configPath string) (*Config, error) {
	result, err := LoadConfigWithPath(configPath)
	if err != nil {
		return nil, err
	}
	return result.Config, nil
}

// LoadConfigWithPath carrega a configuração e retorna também o caminho do arquivo usado
func LoadConfigWithPath(configPath string) (*LoadConfigResult, error) {
	config := &Config{
		Postgres: PostgresConfig{
			Host:           "localhost",
			Port:           5432,
			Database:       "postgres",
			User:           "postgres",
			Password:       "",
			SessionTimeout: Duration{Duration: 24 * time.Hour}, // Padrão: 24 horas
		},
		Proxy: ProxyConfig{
			ListenHost:        "localhost",
			ListenPort:        DefaultListenPort,
			Timeout:           3600 * time.Second,
			KeepaliveInterval: Duration{Duration: 60 * time.Second},
			BeginWait:         Duration{Duration: 30 * time.Second},
			Language:          "en",
		},
		Logging: LoggingConfig{
			Level:     "info",
			File:      "",
			MaxSizeMB: 50,
			MaxFiles:  10,
		},
		History: HistoryConfig{
			RingSize:       20000,
			SharedSessions: []string{"default"},
		},
		Test: TestConfig{
			Schema:         "public",
			ContextTimeout: Duration{Duration: 10 * time.Second},
			QueryTimeout:   Duration{Duration: 5 * time.Second},
			PingTimeout:    Duration{Duration: 3 * time.Second},
		},
		SandboxGroups: BuiltinSandboxGroups(),
	}

	// Determina o caminho do arquivo de configuração
	var finalConfigPath string
	var configFileUsed string

	if configPath != "" {
		// Se fornecido explicitamente, usa o caminho fornecido
		finalConfigPath = configPath
	} else {
		// Por padrão, busca pgrollback.yaml na pasta do executável
		execPath, err := os.Executable()
		if err == nil {
			execDir := filepath.Dir(execPath)
			finalConfigPath = filepath.Join(execDir, "pgrollback.yaml")
		} else {
			workDir, _ := os.Getwd()
			finalConfigPath = filepath.Join(workDir, "config", "pgrollback.yaml")
		}
	}

	// Tenta carregar o arquivo de configuração
	if finalConfigPath != "" {
		data, err := os.ReadFile(finalConfigPath)
		if err == nil {
			if err := yaml.Unmarshal(data, config); err != nil {
				return nil, fmt.Errorf("failed to parse config file %s: %w", finalConfigPath, err)
			}
			// Arquivo carregado e parseado com sucesso
			configFileUsed = finalConfigPath
			testutil.LogIfVerbose("Config file loaded successfully: %s", finalConfigPath)
			testutil.LogIfVerbose("Config values - Proxy: listen_host=%s, listen_port=%d", config.Proxy.ListenHost, config.Proxy.ListenPort)
		} else {
			// Se o arquivo não existir, continua com valores padrão (não é erro)
			// Mas apenas se configPath estava vazio (busca automática)
			if configPath != "" {
				// Se foi especificado explicitamente e não existe, retorna erro
				return nil, fmt.Errorf("config file not found: %s", finalConfigPath)
			}
			// Se não encontrou o arquivo e não foi especificado explicitamente,
			// usa valores padrão e não retorna caminho de arquivo
		}
	}

	loadFromEnv(config)
	config.SandboxGroups = normalizeSandboxGroups(config.SandboxGroups)

	// Log dos valores finais após aplicar variáveis de ambiente
	if configFileUsed != "" {
		testutil.LogIfVerbose("Final config values after env override - Proxy: listen_host=%s, listen_port=%d",
			config.Proxy.ListenHost, config.Proxy.ListenPort)
	}

	if err := validateConfig(config); err != nil {
		return nil, err
	}

	return &LoadConfigResult{
		Config:     config,
		ConfigPath: configFileUsed,
	}, nil
}

// EffectiveConfigPath returns the current config file path if set, otherwise
// falls back to the default resolution used by tests/tools (testutil.ConfigPath).
// This is used by the GUI so both the backend and UI have a single source of truth
// for the expected config file location.
func EffectiveConfigPath() string {
	if p := GetConfigPath(); p != "" {
		return p
	}
	return testutil.ConfigPath()
}

// loadFromEnv overwrites config fields when the corresponding env var is non-empty.
// Precedence: defaults → YAML file → environment (last wins).
func loadFromEnv(config *Config) {
	// Mapeamento de variáveis de ambiente para campos de configuração
	envMappings := []struct {
		envVar    string
		setter    func(string)
		converter func(string) (interface{}, error)
	}{
		// Postgres
		{"POSTGRES_HOST", func(v string) { config.Postgres.Host = v }, nil},
		{"POSTGRES_PORT", func(v string) {
			if p, err := strconv.Atoi(v); err == nil {
				config.Postgres.Port = p
			}
		}, nil},
		{"POSTGRES_DB", func(v string) { config.Postgres.Database = v }, nil},
		{"POSTGRES_USER", func(v string) { config.Postgres.User = v }, nil},
		{"POSTGRES_PASSWORD", func(v string) { config.Postgres.Password = v }, nil},
		{"POSTGRES_SESSION_TIMEOUT", func(v string) {
			if d, err := time.ParseDuration(v); err == nil {
				config.Postgres.SessionTimeout = Duration{Duration: d}
			}
		}, nil},
		// Proxy
		{"PGROLLBACK_LISTEN_HOST", func(v string) { config.Proxy.ListenHost = v }, nil},
		{"PGROLLBACK_LISTEN_PORT", func(v string) {
			if p, err := strconv.Atoi(v); err == nil {
				config.Proxy.ListenPort = p
			}
		}, nil},
		{"PGROLLBACK_TIMEOUT", func(v string) {
			if d, err := time.ParseDuration(v); err == nil {
				config.Proxy.Timeout = d
			}
		}, nil},
		{"PGROLLBACK_KEEPALIVE_INTERVAL", func(v string) {
			if d, err := time.ParseDuration(v); err == nil {
				config.Proxy.KeepaliveInterval = Duration{Duration: d}
			}
		}, nil},
		{"PGROLLBACK_BEGIN_WAIT", func(v string) {
			if d, err := time.ParseDuration(v); err == nil {
				config.Proxy.BeginWait = Duration{Duration: d}
			}
		}, nil},
		{"PGROLLBACK_LANGUAGE", func(v string) { config.Proxy.Language = v }, nil},
		// Logging
		{"PGROLLBACK_LOG_LEVEL", func(v string) { config.Logging.Level = v }, nil},
		{"PGROLLBACK_LOG_FILE", func(v string) { config.Logging.File = v }, nil},
		{"PGROLLBACK_HISTORY_FILE", func(v string) { config.History.File = v }, nil},
		{"PGROLLBACK_SHARED_SESSIONS", func(v string) { config.History.SharedSessions = splitList(v) }, nil},
	}

	for _, mapping := range envMappings {
		if value := os.Getenv(mapping.envVar); value != "" {
			mapping.setter(value)
		}
	}
}

// splitList reads a comma-separated env value, ignoring blanks.
func splitList(v string) []string {
	var out []string
	for _, part := range strings.Split(v, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

func validateConfig(config *Config) error {
	if config.Postgres.Host == "" {
		return fmt.Errorf("POSTGRES_HOST is required")
	}
	if config.Postgres.Port == 0 {
		return fmt.Errorf("POSTGRES_PORT is required")
	}
	if config.Postgres.Database == "" {
		return fmt.Errorf("POSTGRES_DB is required")
	}
	if config.Postgres.User == "" {
		return fmt.Errorf("POSTGRES_USER is required")
	}
	return validateSandboxGroups(config.SandboxGroups)
}

// DefaultListenPort is one above PostgreSQL's 5432, so the proxy can run beside the database it fronts.
const DefaultListenPort = 5433

// PasswordMask is the value returned for password in config API responses and in masked connection strings.
const PasswordMask = "******"

// PostgresConnStringMasked returns a libpq-style keyword connection string for the real database
// with the password replaced by PasswordMask (literal asterisks, not percent-encoded).
func PostgresConnStringMasked(p *PostgresConfig) string {
	if p == nil {
		return ""
	}
	return fmt.Sprintf("host=\"%s\" port=\"%d\" dbname=\"%s\" user=\"%s\" password=\"%s\"",
		p.Host, p.Port, p.Database, p.User, PasswordMask)
}

// ConfigForAPI returns a copy of the config with password masked as PasswordMask for API/UI display.
func ConfigForAPI(c *Config) *Config {
	if c == nil {
		return nil
	}
	out := *c
	out.Postgres.Password = ""
	if c.Postgres.Password != "" {
		out.Postgres.Password = PasswordMask
	}
	return &out
}

// UpdateAndSave merges updated into the current config (keeping existing password if updated sends "" or PasswordMask),
// validates, writes to the config file, and updates in-memory config. Returns error if path is empty or write fails.
func UpdateAndSave(updated *Config) error {
	if updated == nil {
		return fmt.Errorf("config is nil")
	}
	path := GetConfigPath()
	if path == "" {
		return fmt.Errorf("config file path not set (cannot save)")
	}
	current, ok := GetCfgIfSet()
	if !ok {
		return fmt.Errorf("config not initialized")
	}
	merged := *updated
	if updated.Postgres.Password == "" || updated.Postgres.Password == PasswordMask || updated.Postgres.Password == "****" {
		merged.Postgres.Password = current.Postgres.Password
	}
	merged.SandboxGroups = normalizeSandboxGroups(merged.SandboxGroups)
	if err := validateConfig(&merged); err != nil {
		return err
	}
	data, err := yaml.Marshal(&merged)
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	if err := os.WriteFile(path, data, 0644); err != nil {
		return fmt.Errorf("write config file: %w", err)
	}
	SetConfig(&merged)
	return nil
}
