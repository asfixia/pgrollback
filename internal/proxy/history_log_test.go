package proxy

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/asfixia/pgrollback/internal/proxy/gui"
)

func TestHistoryLog_SinceFiltersBySessionAndSeq(t *testing.T) {
	h := NewHistoryLog(10, nil, nil)
	h.append("a", QueryOrigin{Conn: 1}, "SELECT 1")
	h.append("b", QueryOrigin{Conn: 2}, "SELECT 2")
	h.append("a", QueryOrigin{Conn: 1}, "SELECT 3")

	page := h.Since("a", 1, 0)
	if len(page.Entries) != 1 || page.Entries[0].Query != "SELECT 3" || page.Entries[0].Seq != 3 {
		t.Fatalf("Since(a, 1) = %+v, want only seq 3", page.Entries)
	}
	if page.Truncated || page.OldestSeq != 1 || page.LastSeq != 3 {
		t.Errorf("page = %+v, want oldest 1, last 3, not truncated", page)
	}
	if all := h.Since("", 0, 0); len(all.Entries) != 3 {
		t.Errorf("Since(all) len = %d, want 3", len(all.Entries))
	}
}

// A wrapped ring must say so: a leak check reading "nothing after seq N" from a ring that already
// dropped entries after N would report a clean run it never saw.
func TestHistoryLog_TruncatedWhenRingDroppedEntriesAfterSince(t *testing.T) {
	h := NewHistoryLog(3, nil, nil)
	for i := 0; i < 5; i++ {
		h.append("a", QueryOrigin{}, "SELECT 1")
	}
	if page := h.Since("a", 1, 0); !page.Truncated || page.OldestSeq != 3 || len(page.Entries) != 3 {
		t.Errorf("Since(1) = %+v, want truncated with seqs 3..5", page)
	}
	if page := h.Since("a", 2, 0); page.Truncated {
		t.Errorf("Since(2) truncated, want complete (seq 3 is the oldest kept)")
	}
}

func TestHistoryLog_LimitSetsMore(t *testing.T) {
	h := NewHistoryLog(10, nil, nil)
	for i := 0; i < 4; i++ {
		h.append("a", QueryOrigin{}, "SELECT 1")
	}
	page := h.Since("", 0, 2)
	if len(page.Entries) != 2 || !page.More || page.Entries[1].Seq != 2 {
		t.Errorf("Since(limit 2) = %+v, want seqs 1..2 and more", page)
	}
}

func TestHistoryLog_SinkGetsEachFinishedQueryWithOrigin(t *testing.T) {
	var sink bytes.Buffer
	h := NewHistoryLog(10, &sink, nil)
	rec := h.append("parque-cafeeiro", QueryOrigin{Conn: 7, RemoteAddr: "[::1]:5000", AppName: "parque-cafeeiro"}, "SELECT 1")
	if sink.Len() != 0 {
		t.Fatalf("running query written to the sink: %q", sink.String())
	}
	h.finish(rec, 3*time.Millisecond, 2*time.Millisecond)

	var e gui.HistoryEntry
	if err := json.Unmarshal(bytes.TrimSpace(sink.Bytes()), &e); err != nil {
		t.Fatalf("sink line %q: %v", sink.String(), err)
	}
	if e.Seq != 1 || e.TestID != "parque-cafeeiro" || e.Conn != 7 || e.RemoteAddr != "[::1]:5000" || e.Duration != "3ms" || e.Running {
		t.Errorf("sink entry = %+v", e)
	}
	if strings.Count(sink.String(), "\n") != 1 {
		t.Errorf("sink = %q, want one JSON line", sink.String())
	}
}

// The history outlives the sandbox: a destroyed test session's queries stay readable.
func TestHistory_SurvivesSessionDestroy(t *testing.T) {
	p := NewPgRollback("127.0.0.1", 1, "db", "u", "p", time.Minute, time.Hour, 0)
	id := testIDFor(t)
	sess := registerTestSessionForGUI(t, p, id)
	sess.DB.Gui.bindHistory(id, p.historyLog())
	rec := sess.DB.Gui.LogQuery("INSERT INTO t VALUES (1)", QueryOrigin{Conn: 9, AppName: "pgrollback_" + id})
	sess.DB.Gui.FinishQuery(rec, time.Millisecond, 0)

	if err := p.DestroySession(id); err != nil {
		t.Fatalf("DestroySession: %v", err)
	}
	page := p.historyLog().Since(id, 0, 0)
	if len(page.Entries) != 1 || page.Entries[0].Query != "INSERT INTO t VALUES (1)" || page.Entries[0].AppName != "pgrollback_"+id {
		t.Errorf("history after destroy = %+v, want the INSERT with its origin", page.Entries)
	}
}

// The GUI follows the history through these events; a query shows up when it starts and its
// duration when it finishes, both carrying the same seq.
func TestHistoryLog_PublishesAppendAndFinish(t *testing.T) {
	var events []gui.Event
	h := NewHistoryLog(10, nil, nil)
	h.publish = func(e gui.Event) { events = append(events, e) }
	rec := h.append("a", QueryOrigin{Conn: 3}, "SELECT 1")
	h.finish(rec, 2*time.Millisecond, 0)

	if len(events) != 2 || events[0].Type != gui.EventHistoryAppend || events[1].Type != gui.EventHistoryFinish {
		t.Fatalf("events = %+v, want append then finish", events)
	}
	if a, f := events[0].Entry, events[1].Entry; a.Seq != 1 || f.Seq != 1 || !a.Running || f.Running || f.Duration != "2ms" || a.Conn != 3 {
		t.Errorf("append = %+v, finish = %+v", a, f)
	}
}
