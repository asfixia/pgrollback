package proxy

import (
	"strings"
	"time"

	"github.com/asfixia/pgrollback/internal/proxy/gui"
	sqlpkg "github.com/asfixia/pgrollback/pkg/sql"
)

// maxQueryHistory caps each session's view; the global HistoryLog keeps more, across sessions.
const maxQueryHistory = 100

// QueryHistoryEntry is a copy of one query of the session's history.
type QueryHistoryEntry struct {
	Seq    uint64
	Origin QueryOrigin
	Query  string
	At     time.Time
	// Duration is the total wall-clock time the proxy spent on this query, e.g. "12.345ms"; set
	// when the query completes.
	Duration string
	// DBDuration is the portion of Duration spent in the actual round trip(s) to the real
	// PostgreSQL backend. Empty when not tracked for this query (e.g. a composite multi-statement
	// batch whose sub-commands are logged as their own entries - see SafeForwardMultipleCommandsToDB).
	DBDuration string
	// ProxyDuration is Duration minus DBDuration: time the proxy itself spent on this query.
	// Empty whenever DBDuration is empty.
	ProxyDuration string
	Running       bool // true from the moment the query is logged until FinishQuery runs (success or error)
}

// isInternalNoiseQuery returns true for standard driver/internal queries we don't want in the GUI history.
// - DEALLOCATE [name]: sent by many drivers after each prepared statement use (expected protocol cleanup).
func isInternalNoiseQuery(query string) bool {
	q := strings.TrimSpace(query)
	if q == "" {
		return true
	}
	stmts, err := sqlpkg.ParseStatements(q)
	if err != nil || len(stmts) == 0 || stmts[0].Stmt == nil {
		uq := strings.ToUpper(q)
		return strings.HasPrefix(uq, "DEALLOCATE") && (len(uq) == 10 || (len(uq) > 10 && (uq[10] == ' ' || uq[10] == '\t')))
	}
	return sqlpkg.IsDeallocateNoise(stmts[0].Stmt)
}

// bindHistory attaches the session to the server's global history log.
func (g *guiState) bindHistory(testID string, history *HistoryLog) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.testID = testID
	g.history = history
}

func (g *guiState) historyLocked() *HistoryLog {
	if g.history == nil {
		return fallbackHistoryLog
	}
	return g.history
}

// LogQuery records the query as running and returns its record, or nil for internal noise (e.g.
// DEALLOCATE from the driver), which is not recorded. Pass the record to FinishQuery: finishing a
// record, not "the last entry", keeps another connection's query in the same sandbox from
// receiving this one's duration.
func (g *guiState) LogQuery(query string, origin QueryOrigin) *historyRecord {
	if isInternalNoiseQuery(query) {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	rec := g.historyLocked().append(g.testID, origin, query)
	g.queryHistory = append(g.queryHistory, rec)
	if len(g.queryHistory) > maxQueryHistory {
		g.queryHistory = g.queryHistory[1:]
	}
	return rec
}

// LogQueryWithParams records the query with $1, $2, ... substituted by the given args (extended protocol).
func (d *realSessionDB) LogQueryWithParams(query string, args []any, origin QueryOrigin) *historyRecord {
	if len(args) == 0 {
		return d.Gui.LogQuery(query, origin)
	}
	return d.Gui.LogQuery(sqlpkg.SubstituteParams(query, args, ""), origin)
}

// FinishQuery sets the total and DB-only duration of rec and clears Running. Call exactly once
// after the query finishes, on every exit path (callers use defer).
//
// dbElapsed is the portion of elapsed spent in the actual round trip(s) to PostgreSQL; pass 0 when
// that isn't tracked for this call site, which leaves DBDuration/ProxyDuration empty rather than
// reporting a misleading split.
func (g *guiState) FinishQuery(rec *historyRecord, elapsed, dbElapsed time.Duration) {
	if rec == nil {
		return
	}
	g.mu.RLock()
	h := g.historyLocked()
	g.mu.RUnlock()
	h.finish(rec, elapsed, dbElapsed)
}

// historyItems returns the session's history (oldest first) in the GUI shape.
func (g *guiState) historyItems() []gui.QueryHistoryItem {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if len(g.queryHistory) == 0 {
		return nil
	}
	return g.historyLocked().items(g.queryHistory)
}

// GetQueryHistory returns a copy of the session's latest queries (oldest first), at most maxQueryHistory.
func (g *guiState) GetQueryHistory() []QueryHistoryEntry {
	items := g.historyItems()
	if items == nil {
		return nil
	}
	out := make([]QueryHistoryEntry, len(items))
	for i, it := range items {
		at, _ := time.Parse(time.RFC3339Nano, it.At)
		out[i] = QueryHistoryEntry{
			Seq: it.Seq, Query: it.Query, At: at, Duration: it.Duration, DBDuration: it.DBDuration,
			ProxyDuration: it.ProxyDuration, Running: it.Running,
			Origin: QueryOrigin{Conn: it.Conn, RemoteAddr: it.RemoteAddr, AppName: it.AppName, User: it.User, Database: it.Database},
		}
	}
	return out
}

func (g *guiState) lastItem() (gui.QueryHistoryItem, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if len(g.queryHistory) == 0 {
		return gui.QueryHistoryItem{}, false
	}
	return g.historyLocked().items(g.queryHistory[len(g.queryHistory)-1:])[0], true
}

// GetLastQuery returns the last executed query for this session (for GUI/status).
func (g *guiState) GetLastQuery() string {
	it, _ := g.lastItem()
	return it.Query
}

// GetLastQueryDuration returns the duration of the last query in history (for GUI "last query" column), or "" if none.
func (g *guiState) GetLastQueryDuration() string {
	it, _ := g.lastItem()
	return it.Duration
}

// ClearLastQuery removes the last query from the session's view (the global log keeps it).
func (g *guiState) ClearLastQuery() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.queryHistory) > 0 {
		g.queryHistory = g.queryHistory[:len(g.queryHistory)-1]
	}
}

// ClearQueryHistory clears the session's view (GUI "Clear log"); the global log keeps the entries.
func (g *guiState) ClearQueryHistory() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.queryHistory = nil
}
