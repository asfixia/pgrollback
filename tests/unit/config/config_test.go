package config_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"pgrollback/internal/config"
	"pgrollback/internal/testutil"
	tstproxy "pgrollback/tests/unit/proxy"
)

func TestLoadConfig_FromFile(t *testing.T) {
	// Testa carregamento de arquivo específico (path unificado via testutil)
	configPath := testutil.ConfigPath()
	if testutil.ProjectRoot() == "" {
		t.Skip("Could not find project root (go.mod not found)")
	}

	// Verifica se arquivo existe antes de testar
	if _, err := os.Stat(configPath); os.IsNotExist(err) {
		t.Skipf("Config file %s does not exist, skipping test", configPath)
	}

	cfg, err := config.LoadConfig(configPath)

	if err != nil {
		t.Fatalf("config.LoadConfig(%q) error = %v, want nil", configPath, err)
	}

	if cfg == nil {
		t.Fatal("config.LoadConfig() returned nil config")
	}

	// Verifica se os valores do arquivo foram carregados
	if cfg.Postgres.Host == "" {
		t.Error("Postgres.Host should not be empty")
	}

	// Se o arquivo tem valores específicos, verifica
	if cfg.Postgres.Host != "localhost" && cfg.Postgres.Host != "pgdev" {
		t.Logf("Postgres.Host = %s (loaded from file)", cfg.Postgres.Host)
	}
}

func TestLoadConfig_AutoSearch(t *testing.T) {
	// Testa busca automática (sem especificar caminho)
	cfg, err := config.LoadConfig("")

	if err != nil {
		t.Fatalf("config.LoadConfig(\"\") error = %v, want nil", err)
	}

	if cfg == nil {
		t.Fatal("config.LoadConfig() returned nil config")
	}

	// Deve ter valores padrão ou do arquivo encontrado
	if cfg.Postgres.Host == "" {
		t.Error("Postgres.Host should not be empty")
	}
}

func TestLoadConfigInternally(t *testing.T) {
	// Testa valores padrão quando não há arquivo de config
	// Primeiro testa que arquivo inexistente retorna erro quando especificado explicitamente
	cfg, err := config.LoadConfig("nonexistent_file_that_does_not_exist_12345.yaml")

	// Deve retornar erro se arquivo não existe e foi especificado explicitamente
	if err == nil {
		t.Error("config.LoadConfig() should return error when file doesn't exist and path is specified")
	}

	// Testa com busca automática
	// NOTA: LoadConfig("") usa os.Executable() para buscar o arquivo de config,
	// então se houver um arquivo de config no diretório do executável (projeto),
	// ele será carregado. Este teste verifica o comportamento real da busca automática.
	cfg, err = config.LoadConfig("")
	if err != nil {
		t.Fatalf("config.LoadConfig(\"\") error = %v, want nil", err)
	}

	// Se um arquivo de config foi encontrado, os valores podem ser diferentes dos padrões
	// Verificamos apenas que valores essenciais não estão vazios
	if cfg.Postgres.Host == "" {
		t.Error("Postgres.Host should not be empty")
	}
	if cfg.Postgres.Port == 0 {
		t.Error("Postgres.Port should not be zero")
	}
	if cfg.Postgres.Database == "" {
		t.Error("Postgres.Database should not be empty")
	}
	if cfg.Postgres.User == "" {
		t.Error("Postgres.User should not be empty")
	}
	if cfg.Proxy.ListenPort == 0 {
		t.Error("Proxy.ListenPort should not be zero")
	}
	if cfg.Proxy.Timeout == 0 {
		t.Error("Proxy.Timeout should not be zero")
	}
	if cfg.Test.Schema == "" {
		t.Error("Test.Schema should not be empty")
	}
	if cfg.Test.ContextTimeout.Duration == 0 {
		t.Error("Test.ContextTimeout should not be zero")
	}
	if cfg.Test.QueryTimeout.Duration == 0 {
		t.Error("Test.QueryTimeout should not be zero")
	}
	if cfg.Test.PingTimeout.Duration == 0 {
		t.Error("Test.PingTimeout should not be zero")
	}

	// Log informativo sobre se valores padrão ou do arquivo foram usados
	t.Logf("Config loaded - Postgres: host=%s, port=%d, database=%s",
		cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.Database)
	t.Logf("Config loaded - Proxy: listen_port=%d, timeout=%v",
		cfg.Proxy.ListenPort, cfg.Proxy.Timeout)
}

func TestLoadConfig_FromEnvVar(t *testing.T) {
	// Testa se variável de ambiente PGROLLBACK_CONFIG funciona
	originalEnv := os.Getenv("PGROLLBACK_CONFIG")
	defer func() {
		if originalEnv != "" {
			os.Setenv("PGROLLBACK_CONFIG", originalEnv)
		} else {
			os.Unsetenv("PGROLLBACK_CONFIG")
		}
	}()

	// Define variável de ambiente apontando para o arquivo de config
	configPath := "config/pgrollback.yaml"
	os.Setenv("PGROLLBACK_CONFIG", configPath)

	cfg, err := config.LoadConfig(tstproxy.GetConfigPath())
	if err != nil {
		t.Fatalf("config.LoadConfig() with PGROLLBACK_CONFIG error = %v", err)
	}

	if cfg == nil {
		t.Fatal("config.LoadConfig() returned nil config")
	}
}

// clearConfigEnvVars removes process env keys that LoadConfig applies after YAML,
// so tests are not affected by CI or developer shells (POSTGRES_*, PGROLLBACK_*).
func clearConfigEnvVars(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_SESSION_TIMEOUT",
		"PGROLLBACK_LISTEN_HOST", "PGROLLBACK_LISTEN_PORT", "PGROLLBACK_TIMEOUT", "PGROLLBACK_KEEPALIVE_INTERVAL",
		"PGROLLBACK_LANGUAGE", "PGROLLBACK_LOG_LEVEL", "PGROLLBACK_LOG_FILE",
	} {
		t.Setenv(k, "")
	}
}

const testYAMLForPrecedence = `postgres:
  host: yaml-host
  port: 1111
  database: yaml-db
  user: yaml-user
  password: yaml-secret
  session_timeout: 1h
proxy:
  listen_host: yaml-lh
  listen_port: 2222
  timeout: 30s
  keepalive_interval: 15s
  language: en
logging:
  level: yaml-level
  file: /yaml.log
test:
  schema: public
  context_timeout: 10s
  query_timeout: 5s
  ping_timeout: 3s
`

// TestLoadConfig_EnvironmentOverridesYAML checks every env var mapped in loadFromEnv wins over YAML.
func TestLoadConfig_EnvironmentOverridesYAML(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pgrollback.yaml")
	if err := os.WriteFile(path, []byte(testYAMLForPrecedence), 0644); err != nil {
		t.Fatal(err)
	}
	clearConfigEnvVars(t)

	t.Setenv("POSTGRES_HOST", "env-host")
	t.Setenv("POSTGRES_PORT", "9876")
	t.Setenv("POSTGRES_DB", "env-db")
	t.Setenv("POSTGRES_USER", "env-user")
	t.Setenv("POSTGRES_PASSWORD", "env-secret")
	t.Setenv("POSTGRES_SESSION_TIMEOUT", "2h")
	t.Setenv("PGROLLBACK_LISTEN_HOST", "env-lh")
	t.Setenv("PGROLLBACK_LISTEN_PORT", "7654")
	t.Setenv("PGROLLBACK_TIMEOUT", "99s")
	t.Setenv("PGROLLBACK_KEEPALIVE_INTERVAL", "77s")
	t.Setenv("PGROLLBACK_LANGUAGE", "pt")
	t.Setenv("PGROLLBACK_LOG_LEVEL", "env-level")
	t.Setenv("PGROLLBACK_LOG_FILE", "/env.log")

	res, err := config.LoadConfigWithPath(path)
	if err != nil {
		t.Fatalf("LoadConfigWithPath: %v", err)
	}
	c := res.Config

	if c.Postgres.Host != "env-host" {
		t.Errorf("Postgres.Host = %q, want env-host (env should override yaml-host)", c.Postgres.Host)
	}
	if c.Postgres.Port != 9876 {
		t.Errorf("Postgres.Port = %d, want 9876", c.Postgres.Port)
	}
	if c.Postgres.Database != "env-db" {
		t.Errorf("Postgres.Database = %q, want env-db", c.Postgres.Database)
	}
	if c.Postgres.User != "env-user" {
		t.Errorf("Postgres.User = %q, want env-user", c.Postgres.User)
	}
	if c.Postgres.Password != "env-secret" {
		t.Errorf("Postgres.Password = %q, want env-secret", c.Postgres.Password)
	}
	if c.Postgres.SessionTimeout.Duration != 2*time.Hour {
		t.Errorf("Postgres.SessionTimeout = %v, want 2h", c.Postgres.SessionTimeout.Duration)
	}
	if c.Proxy.ListenHost != "env-lh" {
		t.Errorf("Proxy.ListenHost = %q, want env-lh", c.Proxy.ListenHost)
	}
	if c.Proxy.ListenPort != 7654 {
		t.Errorf("Proxy.ListenPort = %d, want 7654", c.Proxy.ListenPort)
	}
	if c.Proxy.Timeout != 99*time.Second {
		t.Errorf("Proxy.Timeout = %v, want 99s", c.Proxy.Timeout)
	}
	if c.Proxy.KeepaliveInterval.Duration != 77*time.Second {
		t.Errorf("Proxy.KeepaliveInterval = %v, want 77s", c.Proxy.KeepaliveInterval.Duration)
	}
	if c.Proxy.Language != "pt" {
		t.Errorf("Proxy.Language = %q, want pt", c.Proxy.Language)
	}
	if c.Logging.Level != "env-level" {
		t.Errorf("Logging.Level = %q, want env-level", c.Logging.Level)
	}
	if c.Logging.File != "/env.log" {
		t.Errorf("Logging.File = %q, want /env.log", c.Logging.File)
	}
}

// TestLoadConfig_PartialEnvYAMLPrecedence ensures unset env vars do not erase YAML; set vars still override.
func TestLoadConfig_PartialEnvYAMLPrecedence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pgrollback.yaml")
	if err := os.WriteFile(path, []byte(testYAMLForPrecedence), 0644); err != nil {
		t.Fatal(err)
	}
	clearConfigEnvVars(t)
	t.Setenv("POSTGRES_HOST", "only-from-env")
	t.Setenv("PGROLLBACK_LISTEN_PORT", "3333")

	res, err := config.LoadConfigWithPath(path)
	if err != nil {
		t.Fatalf("LoadConfigWithPath: %v", err)
	}
	c := res.Config

	if c.Postgres.Host != "only-from-env" {
		t.Errorf("Postgres.Host = %q, want only-from-env", c.Postgres.Host)
	}
	if c.Postgres.Port != 1111 {
		t.Errorf("Postgres.Port = %d, want 1111 from YAML", c.Postgres.Port)
	}
	if c.Postgres.Database != "yaml-db" {
		t.Errorf("Postgres.Database = %q, want yaml-db from YAML", c.Postgres.Database)
	}
	if c.Postgres.User != "yaml-user" {
		t.Errorf("Postgres.User = %q, want yaml-user from YAML", c.Postgres.User)
	}
	if c.Postgres.Password != "yaml-secret" {
		t.Errorf("Postgres.Password = %q, want yaml-secret from YAML", c.Postgres.Password)
	}
	if c.Proxy.ListenHost != "yaml-lh" {
		t.Errorf("Proxy.ListenHost = %q, want yaml-lh from YAML", c.Proxy.ListenHost)
	}
	if c.Proxy.ListenPort != 3333 {
		t.Errorf("Proxy.ListenPort = %d, want 3333 from env", c.Proxy.ListenPort)
	}
}

func TestLoadConfig_ValidYAML(t *testing.T) {
	// Testa se arquivo YAML válido é parseado corretamente (pgrollback.yaml, não transient)
	projectRoot := testutil.ProjectRoot()
	if projectRoot == "" {
		t.Skip("Could not find project root (go.mod not found)")
	}
	configPath := filepath.Join(projectRoot, "config", "pgrollback.yaml")

	// Verifica se arquivo existe
	if _, err := os.Stat(configPath); os.IsNotExist(err) {
		t.Skipf("Config file %s does not exist, skipping test", configPath)
	}

	cfg, err := config.LoadConfig(configPath)
	if err != nil {
		t.Fatalf("LoadConfig() error = %v", err)
	}

	// Verifica estrutura básica
	if cfg.Postgres.Host == "" {
		t.Error("Postgres.Host should not be empty")
	}
	if cfg.Proxy.ListenPort == 0 {
		t.Error("Proxy.ListenPort should not be zero")
	}
	if cfg.Test.Schema == "" {
		t.Error("Test.Schema should not be empty")
	}

	// Verifica se valores foram carregados do arquivo (não são apenas padrões)
	if cfg.Postgres.Host == "localhost" && cfg.Postgres.Port == 5432 {
		t.Log("Using default values (file may have same values as defaults)")
	}
}

func TestLoadConfig_InvalidYAML(t *testing.T) {
	// Cria arquivo YAML inválido temporário
	tempDir := t.TempDir()
	invalidYAML := filepath.Join(tempDir, "invalid.yaml")

	err := os.WriteFile(invalidYAML, []byte("invalid: yaml: content: [unclosed"), 0644)
	if err != nil {
		t.Fatalf("Failed to create invalid YAML file: %v", err)
	}

	cfg, err := config.LoadConfig(invalidYAML)

	if err == nil {
		t.Error("config.LoadConfig() should return error for invalid YAML")
	}
	if cfg != nil {
		t.Error("config.LoadConfig() should return nil config for invalid YAML")
	}
}

func TestLoadConfig_FileNotFound_ExplicitPath(t *testing.T) {
	// Testa erro quando arquivo não existe e caminho foi especificado explicitamente
	cfg, err := config.LoadConfig("nonexistent_file_12345.yaml")

	if err == nil {
		t.Error("config.LoadConfig() should return error when file doesn't exist and path is explicit")
	}
	if cfg != nil {
		t.Error("config.LoadConfig() should return nil config when file doesn't exist")
	}
}

func TestLoadConfig_ProjectRootDetection(t *testing.T) {
	// Testa se consegue encontrar arquivo relativo à raiz do projeto (path unificado)
	if testutil.ProjectRoot() == "" {
		t.Skip("Could not find project root (go.mod not found)")
	}
	configPath := testutil.ConfigPath()

	// Verifica se arquivo existe
	if _, statErr := os.Stat(configPath); statErr == nil {
		// Usa caminho relativo (deve funcionar se executado da raiz)
		relPath := "config/pgrollback.yaml"
		cfg, err := config.LoadConfig(relPath)

		// Se executado da raiz, deve funcionar
		// Se executado de subdiretório, pode falhar (comportamento esperado)
		if err == nil && cfg != nil {
			t.Logf("Successfully loaded config from relative path: %s", relPath)
		} else {
			t.Logf("Relative path failed (expected if not run from root), trying absolute: %v", err)
			// Tenta com caminho absoluto
			cfg, err = config.LoadConfig(configPath)
			if err != nil {
				t.Fatalf("config.LoadConfig() with absolute path error = %v", err)
			}
			if cfg == nil {
				t.Fatal("config.LoadConfig() returned nil config")
			}
		}
	} else {
		t.Skipf("Config file %s does not exist, skipping test", configPath)
	}
}

func TestLoadConfigByCommandLine(t *testing.T) {
	// Cria um diretório temporário e um config mínimo para busca automática
	tempDir := t.TempDir()
	configDir := filepath.Join(tempDir, "config")
	if err := os.MkdirAll(configDir, 0755); err != nil {
		t.Fatalf("mkdir config: %v", err)
	}
	minimalYAML := []byte(`postgres:
  host: localhost
  port: 5432
  database: test
  user: postgres
  password: ""
  session_timeout: 300s
proxy:
  listen_host: localhost
  listen_port: 15433
  timeout: 60s
  keepalive_interval: 60s
logging:
  level: info
  file: ""
test:
  schema: public
  context_timeout: 10s
  query_timeout: 5s
  ping_timeout: 3s
`)
	if err := os.WriteFile(filepath.Join(configDir, "pgrollback.yaml"), minimalYAML, 0644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	// Muda para o diretório temporário
	oldDir, _ := os.Getwd()
	defer os.Chdir(oldDir)
	os.Chdir(tempDir)

	cfg, err := config.LoadConfig("nonexistent.yaml")

	// Deve retornar erro se arquivo não existe e foi especificado explicitamente
	if err == nil {
		t.Error("config.LoadConfig() should return error when file doesn't exist and path is specified")
	}

	// Testa com busca automática (deve usar valores padrão)
	t.Logf("Root Config path: %v", tstproxy.GetConfigPath())
	cfg, err = config.LoadConfig(tstproxy.GetConfigPath())
	if err != nil {
		t.Fatalf("config.LoadConfig(\"\") error = %v, want nil, root considered: %v", err, tstproxy.GetConfigPath())
	}

	// Verifica apenas que os valores padrão foram aplicados (não são vazios/nulos)
	if cfg == nil {
		t.Fatal("config.LoadConfig() returned nil config")
	}
	if cfg.Postgres.Host == "" {
		t.Error("Postgres.Host should not be empty")
	}
	if cfg.Postgres.Port == 0 {
		t.Error("Postgres.Port should not be zero")
	}
	if cfg.Postgres.Database == "" {
		t.Error("Postgres.Database should not be empty")
	}
	if cfg.Postgres.User == "" {
		t.Error("Postgres.User should not be empty")
	}
	if cfg.Proxy.ListenPort == 0 {
		t.Error("Proxy.ListenPort should not be zero")
	}
	if cfg.Proxy.Timeout == 0 {
		t.Error("Proxy.Timeout should not be zero")
	}
	if cfg.Test.Schema == "" {
		t.Error("Test.Schema should not be empty")
	}
}
