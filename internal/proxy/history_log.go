package proxy

import (
	"encoding/json"
	"io"
	"log"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/asfixia/pgrollback/internal/config"
	"github.com/asfixia/pgrollback/internal/proxy/gui"
	"github.com/asfixia/pgrollback/pkg/logger"
)

// QueryOrigin is the client connection a query came from. pgrollback only sees the PostgreSQL
// startup message and the TCP peer, never the HTTP request behind it, so this is all it can tell
// about where a query (e.g. one that landed in a shared sandbox) was sent from.
type QueryOrigin struct {
	Conn       uint64
	RemoteAddr string
	AppName    string // application_name exactly as the client sent it ("" when unset)
	User       string
	Database   string
}

var connCounter atomic.Uint64

func nextConnNumber() uint64 { return connCounter.Add(1) }

// historyRecord is one logged query. Sessions index the same records the global log holds, so a
// query has a single copy whose fields are guarded by its log's mutex.
type historyRecord struct {
	seq           uint64
	testID        string
	origin        QueryOrigin
	query         string
	at            time.Time
	duration      string
	dbDuration    string
	proxyDuration string
	running       bool
}

// HistoryLog keeps the most recent queries of every session in one ring, so the history outlives
// the sandbox it belongs to and a reader can ask "everything since seq N" without the per-session
// cap hiding entries. Finished queries are also appended to an optional JSONL sink.
type HistoryLog struct {
	mu     sync.Mutex
	ring   []*historyRecord
	start  int // index of the oldest record when the ring is full
	seq    uint64
	sink   io.Writer
	shared []string
	// publish streams each append/finish to the GUI (nil: nobody listens).
	publish func(gui.Event)
}

const defaultHistoryRingSize = 20000

func NewHistoryLog(ringSize int, sink io.Writer, shared []string) *HistoryLog {
	if ringSize <= 0 {
		ringSize = defaultHistoryRingSize
	}
	return &HistoryLog{ring: make([]*historyRecord, 0, ringSize), sink: sink, shared: shared}
}

// newHistoryLogFromConfig builds the server's log from the history section of the config. A sink
// that cannot be opened only costs the JSONL copy, never the proxy.
func newHistoryLogFromConfig() *HistoryLog {
	config.Init() // idempotent; unit tests build a PgRollback without loading a config
	cfg, ok := config.GetCfgIfSet()
	if !ok {
		return NewHistoryLog(0, nil, nil)
	}
	h := cfg.History
	var sink io.Writer
	if h.File != "" {
		w, err := logger.NewRotatingFile(h.File, int64(cfg.Logging.MaxSizeMB)*1024*1024, cfg.Logging.MaxFiles)
		if err != nil {
			log.Printf("[HISTORY] cannot open %s: %v", h.File, err)
		} else {
			sink = w
		}
	}
	shared := h.SharedSessions
	if !slices.Contains(shared, "default") {
		shared = append([]string{"default"}, shared...)
	}
	return NewHistoryLog(h.RingSize, sink, shared)
}

var fallbackHistoryLog = NewHistoryLog(0, nil, nil)

func (p *PgRollback) historyLog() *HistoryLog {
	if p.History == nil {
		return fallbackHistoryLog
	}
	return p.History
}

func (h *HistoryLog) append(testID string, origin QueryOrigin, query string) *historyRecord {
	h.mu.Lock()
	h.seq++
	rec := &historyRecord{seq: h.seq, testID: testID, origin: origin, query: query, at: time.Now(), running: true}
	if len(h.ring) < cap(h.ring) {
		h.ring = append(h.ring, rec)
	} else {
		h.ring[h.start] = rec
		h.start = (h.start + 1) % len(h.ring)
	}
	entry, publish := rec.entryLocked(), h.publish
	h.mu.Unlock()
	if publish != nil {
		publish(gui.Event{Type: gui.EventHistoryAppend, Entry: &entry})
	}
	return rec
}

// LastSeq is the seq of the newest query (0 when none).
func (h *HistoryLog) LastSeq() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.seq
}

func (h *HistoryLog) finish(rec *historyRecord, elapsed, dbElapsed time.Duration) {
	h.mu.Lock()
	rec.running = false
	rec.duration = ""
	if elapsed != 0 {
		rec.duration = elapsed.String()
	}
	rec.dbDuration, rec.proxyDuration = "", ""
	if dbElapsed > 0 {
		rec.dbDuration = dbElapsed.String()
		rec.proxyDuration = (elapsed - dbElapsed).String()
	}
	entry := rec.entryLocked()
	sink, publish := h.sink, h.publish
	h.mu.Unlock()
	if sink != nil {
		if line, err := json.Marshal(entry); err == nil {
			_, _ = sink.Write(append(line, '\n'))
		}
	}
	if publish != nil {
		publish(gui.Event{Type: gui.EventHistoryFinish, Entry: &entry})
	}
}

func (r *historyRecord) entryLocked() gui.HistoryEntry {
	return gui.HistoryEntry{
		TestID: r.testID,
		QueryHistoryItem: gui.QueryHistoryItem{
			Query: r.query, At: r.at.Format(time.RFC3339Nano), Duration: r.duration,
			DBDuration: r.dbDuration, ProxyDuration: r.proxyDuration, Running: r.running,
			Seq: r.seq, Conn: r.origin.Conn, RemoteAddr: r.origin.RemoteAddr, AppName: r.origin.AppName,
			User: r.origin.User, Database: r.origin.Database,
		},
	}
}

func (h *HistoryLog) items(recs []*historyRecord) []gui.QueryHistoryItem {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]gui.QueryHistoryItem, len(recs))
	for i, r := range recs {
		out[i] = r.entryLocked().QueryHistoryItem
	}
	return out
}

// Since returns, oldest first, up to limit entries with seq > sinceSeq (of testID only, when
// set). Truncated means entries after sinceSeq were already dropped from the ring, so "nothing
// found" cannot be read as "nothing happened".
func (h *HistoryLog) Since(testID string, sinceSeq uint64, limit int) gui.HistoryPage {
	shared := slices.Clone(h.shared)
	for _, name := range groupSandboxNames() {
		if !slices.Contains(shared, name) {
			shared = append(shared, name)
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	page := gui.HistoryPage{LastSeq: h.seq, SharedSessions: shared, Entries: []gui.HistoryEntry{}}
	if len(h.ring) == 0 {
		return page
	}
	page.OldestSeq = h.ring[h.start].seq
	page.Truncated = sinceSeq+1 < page.OldestSeq
	for i := 0; i < len(h.ring); i++ {
		r := h.ring[(h.start+i)%len(h.ring)]
		if r.seq <= sinceSeq || (testID != "" && r.testID != testID) {
			continue
		}
		if limit > 0 && len(page.Entries) == limit {
			page.More = true
			break
		}
		page.Entries = append(page.Entries, r.entryLocked())
	}
	return page
}
