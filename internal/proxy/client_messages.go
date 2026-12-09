package proxy

import "fmt"

// clientMessage is an error the proxy itself sends to clients (PostgreSQL's own errors pass
// through as PostgreSQL wrote them), in English and in Portuguese.
type clientMessage struct{ en, pt string }

var (
	msgInvalidCommand      = clientMessage{"invalid pgrollback command: %s", "comando pgrollback inválido: %s"}
	msgUnknownAction       = clientMessage{"unknown action: %s", "ação desconhecida: %s"}
	msgSessionNotFound     = clientMessage{"session not found for testID: %s", "sessão não encontrada para testID: %s"}
	msgSessionNoDB         = clientMessage{"session has no DB for testID: %s", "sessão sem DB para testID: %s"}
	msgSessionNoConnection = clientMessage{"session has no connection for testID: %s", "sessão sem conexão para testID: %s"}
	msgNoActiveTransaction = clientMessage{"session has no active transaction for testID: %s", "sessão sem transação ativa para testID: %s"}
	msgPortalNotFound      = clientMessage{"portal or statement not found for execution (portal=%q)", "portal ou statement não encontrado para execução (portal=%q)"}
	msgBackendUnavailable  = clientMessage{"backend connection unavailable", "conexão backend indisponível"}
	msgTCLFailed           = clientMessage{"failed to execute TCL command: %w", "falha ao executar comando TCL: %w"}
	msgQueryFailed         = clientMessage{"failed to execute query: %w", "falha ao executar consulta: %w"}
	msgNoResult            = clientMessage{"query returned no result", "a consulta não retornou resultado"}
	msgGuardStart          = clientMessage{"failed to start guard savepoint: %w, sql: '''%s'''", "falha ao iniciar savepoint de guarda: %w, sql: '''%s'''"}
	msgGuardRelease        = clientMessage{"failed to release guard savepoint: %w, sql: '''%s'''", "falha no commit de guarda: %w, sql: '''%s'''"}
	msgGuardRollback       = clientMessage{"failed to roll back guard savepoint: %w", "falha no rollback de guarda: %w"}
	msgMultiSavepoint      = clientMessage{"failed to create multi-command savepoint: %w", "falha ao criar savepoint para múltiplos comandos: %w"}
	msgMultiRelease        = clientMessage{"failed to run RELEASE SAVEPOINT: %w", "erro ao executar RELEASE SAVEPOINT: %w"}
	msgMultiRollback       = clientMessage{"failed to run ROLLBACK TO SAVEPOINT and RELEASE SAVEPOINT: %w", "erro ao executar ROLLBACK TO SAVEPOINT e RELEASE SAVEPOINT: %w"}
	msgMultiResults        = clientMessage{"failed to process multi-command results: %w", "erro ao processar múltiplos resultados: %w"}
	msgCloseResultReader   = clientMessage{"failed to close result reader: %w", "erro ao fechar result reader: %w"}
	msgFlushMultiResults   = clientMessage{"failed to flush multi-command results: %w", "falha no flush de múltiplos resultados: %w"}
	msgFlushSelectResults  = clientMessage{"failed to flush select results: %w", "falha no flush dos resultados do select: %w"}
)

// clientErrorf formats m in the language of proxy.language ("en" unless set to "pt").
func clientErrorf(m clientMessage, args ...any) error {
	format := m.en
	if cfg, ok := currentConfig(); ok && cfg.Proxy.Language == "pt" {
		format = m.pt
	}
	return fmt.Errorf(format, args...)
}
