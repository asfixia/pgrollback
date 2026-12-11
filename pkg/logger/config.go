package logger

import (
	"io"
	"log"
	"os"

	"github.com/asfixia/pgrollback/internal/config"
)

// InitFromConfig inicializa o logger padrão a partir da configuração
// Se config for nil, usa valores padrão (INFO level, stderr)
func InitFromConfig(cfg *config.Config) error {
	var level LogLevel = INFO
	var output io.Writer = os.Stderr

	if cfg != nil && cfg.Logging.Level != "" {
		level = ParseLogLevel(cfg.Logging.Level)
	}

	if cfg != nil && cfg.Logging.File != "" {
		file, err := NewRotatingFile(cfg.Logging.File, int64(cfg.Logging.MaxSizeMB)*1024*1024, cfg.Logging.MaxFiles)
		if err != nil {
			return err
		}
		output = file
		// Most of the proxy logs through the standard log package; without this only logger.* calls
		// would reach the file and rotation.
		log.SetOutput(file)
	}

	logger := NewLogger(level, "", log.LstdFlags)
	logger.SetOutput(output)
	SetDefaultLogger(logger)

	return nil
}
