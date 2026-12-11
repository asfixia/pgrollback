package proxy

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/davecgh/go-spew/spew"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/asfixia/pgrollback/pkg/sql"
)

// ErrNoOpenUserTransaction is returned when COMMIT or ROLLBACK is executed but there is no open user transaction on this connection.
var ErrNoOpenUserTransaction = errors.New("there is no open transaction on this connection")

const pgrollbackSavepointPrefix = "pgrollback_v_"

// PrintR é uma função utilitária similar ao print_r do PHP
// Imprime estruturas de dados de forma legível para debugging
func PrintR(v interface{}) string {
	return spew.Sdump(v)
}

// printR é um alias não-exportado para compatibilidade interna
func printR(v interface{}) string {
	return PrintR(v)
}

// printRLog imprime usando log.Printf (similar ao print_r do PHP)
func printRLog(format string, v interface{}) {
	log.Printf(format, printR(v))
}

// proxyConnection gerencia uma conexão proxy entre cliente e PostgreSQL
// Intercepta apenas SQL (Query) para modificar, mantendo resto transparente.
// userOpenTransactionCount tracks how many user BEGINs (converted to SAVEPOINT) have not
// been closed by COMMIT/ROLLBACK on this connection; on disconnect we roll back that many
// savepoints to match real PostgreSQL behavior (implicit rollback on disconnect).
// Per-connection statement/portal maps avoid collisions when multiple connections share the same session (testID).
// Prepared statements are tracked per connection; "DEALLOCATE ALL" is faked to only deallocate
// statements prepared on this connection, and on disconnect we deallocate all of this connection's
// statements so the shared backend stays clean.
type proxyConnection struct {
	origin                   QueryOrigin // recorded with every query this connection runs
	testID                   string
	cancelKey                pgproto3.BackendKeyData // sent at startup; a CancelRequest with it targets this connection
	executing                atomic.Bool             // a query is being processed (cancel is forwarded only then)
	suspendedPortals         map[string]*suspendedPortal
	clientConn               net.Conn
	backend                  *pgproto3.Backend
	server                   *Server
	mu                       sync.Mutex
	userOpenTransactionCount int

	// Per-connection Extended Query state (statement/portal names are client names; backend uses prefixed names).
	preparedStatements       map[string]string
	statementDescs           map[string]*pgconn.StatementDescription
	portalToStatement        map[string]string
	portalParams             map[string][][]byte
	portalFormatCodes        map[string][]int16
	portalResultFormats      map[string][]int16
	multiStatementStatements map[string]struct{} // statement names that are multi-statement (not prepared on backend)

	// extendedQueryPendingError holds an error from a failed extended-query message (Parse, Describe,
	// Bind, Execute). Per the PostgreSQL wire protocol, ReadyForQuery is only sent in response to
	// Sync, NOT after each individual extended-query error. While this is non-nil, subsequent
	// messages in the same pipeline cycle echo the cached error (no RFQ) until Sync clears it.
	extendedQueryPendingError error
}

// startProxy inicia o proxy usando a sessão existente
// A sessão já tem conexão PostgreSQL autenticada e transação ativa
func (server *Server) startProxy(testID string, clientConn net.Conn, backend *pgproto3.Backend, origin QueryOrigin) {
	proxy := &proxyConnection{
		origin:                   origin,
		testID:                   testID,
		cancelKey:                newCancelKey(origin.Conn),
		clientConn:               clientConn,
		backend:                  backend,
		server:                   server,
		preparedStatements:       make(map[string]string),
		statementDescs:           make(map[string]*pgconn.StatementDescription),
		portalToStatement:        make(map[string]string),
		portalParams:             make(map[string][][]byte),
		portalFormatCodes:        make(map[string][]int16),
		portalResultFormats:      make(map[string][]int16),
		multiStatementStatements: make(map[string]struct{}),
	}

	if err := proxy.sendInitialProtocolMessages(); err != nil {
		log.Printf("[PROXY] Failed to send initial protocol messages: %v", err)
		return
	}

	session := server.PgRollback.GetSession(testID)
	if session == nil {
		log.Printf("[PROXY] no session for testID=%s after startup", testID)
		return
	}
	if !session.registerProxyClient(clientConn) {
		log.Printf("[PROXY] session %s is tearing down; rejecting proxy client", testID)
		return
	}

	server.cancels.register(proxy)
	defer server.cancels.unregister(proxy)

	// Inicia o loop de mensagens refatorado em message_loop.go
	// unregisterProxyClient is deferred inside RunMessageLoop so it runs before disconnect cleanup;
	// otherwise destroySessionCore's WaitGroup wait would deadlock waiting on this goroutine.
	proxy.RunMessageLoop(session)
}

// connectionID returns an opaque id for this connection so session_db can allow nested BEGIN
// on the same connection while rejecting BEGIN from a different connection.
func (p *proxyConnection) connectionID() ConnectionID {
	return ConnectionID(uintptr(unsafe.Pointer(p)))
}

// backendStmtName returns the name to use on the backend for a client statement name. Named
// statements are prefixed so multiple connections sharing the same backend do not collide.
//
// The client's unnamed statement gets a backend name too: PostgreSQL drops its own unnamed
// statement on the next simple Query (the proxy runs guard savepoints between Parse and Execute)
// and the other client connections of the sandbox share it. "u" cannot collide with "c%d_name".
func (p *proxyConnection) backendStmtName(clientName string) string {
	if clientName == "" {
		return fmt.Sprintf("u%d", p.connectionID())
	}
	return fmt.Sprintf("c%d_%s", p.connectionID(), clientName)
}

// rewriteDEALLOCATEForBackend rewrites a DEALLOCATE simple-query so the backend sees
// this connection's prefixed statement names. Multiple client connections (same testID)
// share one backend but each has its own prepared statements; we track them per connection
// and "DEALLOCATE ALL" is faked to only deallocate statements prepared on this connection.
// Returns (rewritten commands, true, names deallocated) if query was DEALLOCATE; otherwise (nil, false, nil).
// For "DEALLOCATE name" returns one command and [name]. For "DEALLOCATE ALL" returns
// one DEALLOCATE per prepared statement owned by this connection (or ["SELECT 1"] and nil if none).
// Uses AST (sql.ParseDeallocate) so comments are handled by the PG parser.
func (p *proxyConnection) rewriteDEALLOCATEForBackend(query string) (rewritten []string, isDEALLOCATE bool, deallocatedNames []string) {
	stmts, err := sql.ParseStatements(query)
	if err != nil || len(stmts) == 0 || stmts[0].Stmt == nil {
		return nil, false, nil
	}
	name, isAll, ok := sql.ParseDeallocate(stmts[0].Stmt)
	if !ok {
		return nil, false, nil
	}
	if isAll {
		names := p.copyPreparedStatementNames()
		for _, n := range names {
			if p.IsMultiStatement(n) {
				continue
			}
			rewritten = append(rewritten, "DEALLOCATE "+p.backendStmtName(n))
			deallocatedNames = append(deallocatedNames, n)
		}
		if len(rewritten) == 0 {
			rewritten = []string{"SELECT 1"}
		}
		return rewritten, true, deallocatedNames
	}
	return []string{"DEALLOCATE " + p.backendStmtName(name)}, true, []string{name}
}

// SetPreparedStatement stores the intercepted query for the given statement name (Extended Query).
func (p *proxyConnection) SetPreparedStatement(statementName, query string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.preparedStatements[statementName] = query
}

// GetStatementDescription returns the cached StatementDescription for the given statement name, or nil.
func (p *proxyConnection) GetStatementDescription(name string) *pgconn.StatementDescription {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.GetStatementDescriptionLocked(name)
}

func (p *proxyConnection) GetStatementDescriptionLocked(name string) *pgconn.StatementDescription {
	return p.statementDescs[name]
}

// SetStatementDescription caches a pgconn.StatementDescription for later use by Describe and ExecPrepared.
func (p *proxyConnection) SetStatementDescription(name string, sd *pgconn.StatementDescription) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.SetStatementDescriptionLocked(name, sd)
}

func (p *proxyConnection) SetStatementDescriptionLocked(name string, sd *pgconn.StatementDescription) {
	p.statementDescs[name] = sd
}

// BindPortal records which portal is bound to which statement and stores the bound parameters and format codes.
func (p *proxyConnection) BindPortal(portalName, statementName string, parameters [][]byte, formatCodes []int16, resultFormatCodes ...[]int16) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.suspendedPortals, portalName)
	p.portalToStatement[portalName] = statementName
	if parameters != nil {
		dup := make([][]byte, len(parameters))
		for i, param := range parameters {
			if param != nil {
				dup[i] = make([]byte, len(param))
				copy(dup[i], param)
			}
		}
		p.portalParams[portalName] = dup
	} else {
		p.portalParams[portalName] = nil
	}
	if formatCodes != nil {
		dup := make([]int16, len(formatCodes))
		copy(dup, formatCodes)
		p.portalFormatCodes[portalName] = dup
	} else {
		delete(p.portalFormatCodes, portalName)
	}
	if len(resultFormatCodes) > 0 && resultFormatCodes[0] != nil {
		dup := make([]int16, len(resultFormatCodes[0]))
		copy(dup, resultFormatCodes[0])
		p.portalResultFormats[portalName] = dup
	} else {
		delete(p.portalResultFormats, portalName)
	}
}

// QueryForPortal returns the query, bound parameters, and format codes for the given portal, or ("", nil, nil, false) if not found.
func (p *proxyConnection) QueryForPortal(portalName string) (query string, params [][]byte, formatCodes []int16, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	statementName := p.portalToStatement[portalName]
	query = p.preparedStatements[statementName]
	params = p.portalParams[portalName]
	formatCodes = p.portalFormatCodes[portalName]
	return query, params, formatCodes, query != ""
}

// PortalStatementName returns the statement name bound to the given portal.
func (p *proxyConnection) PortalStatementName(portalName string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.portalToStatement[portalName]
}

// PortalResultFormats returns the ResultFormatCodes for the given portal, or nil.
func (p *proxyConnection) PortalResultFormats(portalName string) []int16 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.portalResultFormats[portalName]
}

// GetStatementDescriptionForPortal returns the cached StatementDescription for the statement bound to the given portal.
func (p *proxyConnection) GetStatementDescriptionForPortal(portalName string) *pgconn.StatementDescription {
	p.mu.Lock()
	defer p.mu.Unlock()
	stmtName := p.portalToStatement[portalName]
	return p.statementDescs[stmtName]
}

// CloseStatementOrPortal removes the statement or portal from the per-connection maps (objectType 'S' or 'P').
func (p *proxyConnection) CloseStatementOrPortal(objectType byte, name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch objectType {
	case 'S':
		delete(p.preparedStatements, name)
		delete(p.statementDescs, name)
		delete(p.multiStatementStatements, name)
	case 'P':
		delete(p.suspendedPortals, name)
		delete(p.portalToStatement, name)
		delete(p.portalParams, name)
		delete(p.portalFormatCodes, name)
		delete(p.portalResultFormats, name)
	}
}

// copyPreparedStatementNames returns a copy of all prepared statement names (for disconnect cleanup).
func (p *proxyConnection) copyPreparedStatementNames() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	names := make([]string, 0, len(p.preparedStatements))
	for n := range p.preparedStatements {
		names = append(names, n)
	}
	return names
}

// RemovePreparedStatements removes the given statement names from per-connection tracking
// (and any portals bound to those statements). Call after executing DEALLOCATE so the
// next DEALLOCATE ALL or disconnect only considers still-allocated statements.
func (p *proxyConnection) RemovePreparedStatements(names []string) {
	if len(names) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	nameSet := make(map[string]struct{}, len(names))
	for _, n := range names {
		nameSet[n] = struct{}{}
	}
	for n := range nameSet {
		delete(p.preparedStatements, n)
		delete(p.statementDescs, n)
		delete(p.multiStatementStatements, n)
		// Remove portals that were bound to this statement
		for portal, stmt := range p.portalToStatement {
			if stmt == n {
				delete(p.portalToStatement, portal)
				delete(p.portalParams, portal)
				delete(p.portalFormatCodes, portal)
				delete(p.portalResultFormats, portal)
			}
		}
	}
}

// clearStatementPortalState clears all per-connection statement/portal maps (call after deallocate on disconnect).
func (p *proxyConnection) clearStatementPortalState() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.preparedStatements = make(map[string]string)
	p.statementDescs = make(map[string]*pgconn.StatementDescription)
	p.portalToStatement = make(map[string]string)
	p.portalParams = make(map[string][][]byte)
	p.portalFormatCodes = make(map[string][]int16)
	p.portalResultFormats = make(map[string][]int16)
	p.multiStatementStatements = make(map[string]struct{})
	p.suspendedPortals = nil
}

// deallocateBackendStatementsOnDisconnect deallocates all backend prepared statements that were
// created by this proxy connection (skips multi-statement; those were never prepared on backend)
// and clears this connection's local statement/portal tracking.
//
// Call on disconnect so the shared backend session stays clean.
//
// Concurrency: multiple proxy connections can share the same backend DB (same testID/session).
// We take the session DB run-lock (realSessionDB.LockRun) around each DEALLOCATE so:
// - we don't interleave with other operations that also require the run-lock, and
// - other connections that inspect backend prepared statements observe a consistent state.
func (p *proxyConnection) deallocateBackendStatementsOnDisconnect(testID string) {
	session := p.server.PgRollback.GetSession(testID)
	if session == nil || session.DB == nil {
		return
	}
	keptValidSessionDB := session.DB
	keptValidBackendPgConn := keptValidSessionDB.PgConn()
	if keptValidBackendPgConn == nil {
		p.clearStatementPortalState()
		return
	}
	for _, name := range p.copyPreparedStatementNames() {
		if p.IsMultiStatement(name) {
			continue
		}
		backendName := p.backendStmtName(name)
		keptValidSessionDB.LockRun()
		_ = keptValidBackendPgConn.Deallocate(context.Background(), backendName)
		keptValidSessionDB.UnlockRun()
	}
	p.clearStatementPortalState()
}

// rollbackUserSavepointsOnDisconnect rolls back any open user savepoints (from BEGIN not yet
// COMMIT/ROLLBACK) when this connection disconnects, so the session state matches real PostgreSQL
// behavior (implicit rollback on disconnect). Uses session from p.server.PgRollback.GetSession(testID).
func (p *proxyConnection) rollbackUserSavepointsOnDisconnect(testID string) {
	session := p.server.PgRollback.GetSession(testID)
	if session == nil || session.DB == nil {
		return
	}
	if count := p.GetUserOpenTransactionCount(); count > 0 {
		err := session.DB.RollbackUserSavepointsOnDisconnect(context.Background(), count)
		if err != nil {
			log.Printf("[PROXY] Error rolling back user savepoints on disconnect: %v", err)
		}
	}
}

// releaseOpenTransactionOnDisconnect releases this connection's claim on the session's open
// transaction when the connection disconnects. Uses session from p.server.PgRollback.GetSession(testID).
func (p *proxyConnection) releaseOpenTransactionOnDisconnect(testID string) {
	session := p.server.PgRollback.GetSession(testID)
	if session == nil || session.DB == nil {
		return
	}
	session.DB.ReleaseOpenTransaction(p.connectionID())
}

// SetMultiStatement marks the given statement name as multi-statement (not prepared on backend).
func (p *proxyConnection) SetMultiStatement(statementName string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.multiStatementStatements[statementName] = struct{}{}
}

// IsMultiStatement returns true if the statement is a multi-statement (run via batch, not ExecPrepared).
func (p *proxyConnection) IsMultiStatement(statementName string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.multiStatementStatements[statementName]
	return ok
}

// IncrementUserOpenTransactionCount is called when a user BEGIN (converted to SAVEPOINT) is executed on this connection.
func (p *proxyConnection) IncrementUserOpenTransactionCount() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.userOpenTransactionCount++
}

// DecrementUserOpenTransactionCount is called when a user COMMIT or ROLLBACK (RELEASE or ROLLBACK TO SAVEPOINT) is executed.
// Returns ErrNoOpenUserTransaction if the count is already 0.
func (p *proxyConnection) DecrementUserOpenTransactionCount() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.userOpenTransactionCount <= 0 {
		return ErrNoOpenUserTransaction
	}
	p.userOpenTransactionCount--
	return nil
}

// GetUserOpenTransactionCount returns how many user transactions are still open on this connection (for rollback on disconnect).
func (p *proxyConnection) GetUserOpenTransactionCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.getUserOpenTransactionCountLocked()
}

func (p *proxyConnection) getUserOpenTransactionCountLocked() int {
	return p.userOpenTransactionCount
}

// ApplyTCLSuccessTracking is called only after a TCL command (SAVEPOINT/RELEASE/ROLLBACK TO) has been successfully executed.
// It updates session SavepointLevel (increment on SAVEPOINT), per-connection user transaction count, and releases the
// session claim when the connection's count drops to zero. Applies to every statement in the query (e.g. "ROLLBACK TO ...; RELEASE ...").
func (p *proxyConnection) ApplyTCLSuccessTracking(query string, session *TestSession) error {
	if session == nil || session.DB == nil {
		return nil
	}
	stmts, err := sql.ParseStatements(query)
	if err != nil || len(stmts) == 0 {
		return nil
	}
	for _, raw := range stmts {
		stmt := raw.Stmt
		if stmt == nil {
			continue
		}
		savepointName := sql.GetSavepointName(stmt)
		if savepointName == "" || !strings.HasPrefix(savepointName, pgrollbackSavepointPrefix) {
			continue
		}
		if sql.IsSavepoint(stmt) {
			if savepointName != session.DB.GetNextSavepointName() {
				continue
			}
			session.DB.IncrementSavepointLevel()
			p.IncrementUserOpenTransactionCount()
			continue
		}
		if sql.IsRollbackToSavepoint(stmt) {
			if savepointName != session.DB.GetSavepointName() {
				continue
			}
			continue
		}
		if sql.IsReleaseSavepoint(stmt) {
			if savepointName != session.DB.GetSavepointName() {
				continue
			}
			if err := p.DecrementUserOpenTransactionCount(); err != nil {
				return err
			}
			session.DB.DecrementSavepointLevel()
			if p.GetUserOpenTransactionCount() == 0 {
				session.DB.ReleaseOpenTransaction(p.connectionID())
			}
			continue
		}
	}
	return nil
}

// ApplyTCLSuccessTrackingLocked is like ApplyTCLSuccessTracking but uses only session.DB methods that do not acquire d.mu.
// Applies to every statement in the query. Call only while the caller holds session.DB's lock (e.g. LockRun).
func (p *proxyConnection) ApplyTCLSuccessTrackingLocked(query string, session *TestSession) error {
	if session == nil || session.DB == nil {
		return nil
	}
	stmts, err := sql.ParseStatements(query)
	if err != nil || len(stmts) == 0 {
		return nil
	}
	for _, raw := range stmts {
		stmt := raw.Stmt
		if stmt == nil {
			continue
		}
		savepointName := sql.GetSavepointName(stmt)
		if savepointName == "" || !strings.HasPrefix(savepointName, pgrollbackSavepointPrefix) {
			continue
		}
		if sql.IsSavepoint(stmt) {
			if savepointName != session.DB.getNextSavepointNameLocked() {
				continue
			}
			session.DB.incrementSavepointLevelLocked()
			p.IncrementUserOpenTransactionCount()
			continue
		}
		if sql.IsRollbackToSavepoint(stmt) {
			if savepointName != session.DB.getSavepointNameLocked() {
				continue
			}
			continue
		}
		if sql.IsReleaseSavepoint(stmt) {
			if savepointName != session.DB.getSavepointNameLocked() {
				continue
			}
			if err := p.DecrementUserOpenTransactionCount(); err != nil {
				return err
			}
			session.DB.decrementSavepointLevelLocked()
			if p.getUserOpenTransactionCountLocked() == 0 {
				session.DB.releaseOpenTransactionLocked(p.connectionID())
			}
			continue
		}
	}
	return nil
}

// sendInitialProtocolMessages sends the initial PostgreSQL protocol messages to the client.
// When we have a cache from the real PostgreSQL (first connection), we replay those;
// otherwise we fall back to hardcoded defaults.
func (p *proxyConnection) sendInitialProtocolMessages() error {
	cache := p.server.PgRollback.GetBackendStartupCache()
	if cache != nil && len(cache.ParameterStatuses) > 0 {
		for i := range cache.ParameterStatuses {
			ps := &cache.ParameterStatuses[i]
			p.backend.Send(&pgproto3.ParameterStatus{Name: ps.Name, Value: ps.Value})
		}
		p.backend.Send(&p.cancelKey)
	} else {
		p.backend.Send(&pgproto3.ParameterStatus{Name: "server_version", Value: "14.0"})
		p.backend.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
		p.backend.Send(&pgproto3.ParameterStatus{Name: "DateStyle", Value: "ISO"})
		p.backend.Send(&p.cancelKey)
	}
	p.backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})

	if err := p.backend.Flush(); err != nil {
		return fmt.Errorf("failed to flush initial protocol messages: %w", err)
	}
	return nil
}
