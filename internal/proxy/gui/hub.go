package gui

import "sync"

// EventType identifies the shape of an Event's payload.
type EventType string

const (
	// EventSnapshot carries the full session list (sent on subscribe, and on
	// structural changes: session created/destroyed, history cleared in bulk).
	EventSnapshot EventType = "snapshot"
	// EventSessionUpdate carries a single changed session (query started/finished).
	EventSessionUpdate EventType = "session_update"
	// EventHistoryAppend / EventHistoryFinish carry one query of the global history when it starts
	// and when it finishes. A client that sees a gap in Seq reads the missing ones from /api/history.
	EventHistoryAppend EventType = "history_append"
	EventHistoryFinish EventType = "history_finish"
)

// Event is one message pushed to GUI subscribers (e.g. over SSE).
// Sessions sent in events carry no QueryHistory: the history travels as its own events.
type Event struct {
	Type     EventType     `json:"type"`
	Session  *SessionInfo  `json:"session,omitempty"`
	Sessions []SessionInfo `json:"sessions,omitempty"`
	Entry    *HistoryEntry `json:"entry,omitempty"`
	LastSeq  uint64        `json:"last_seq,omitempty"` // snapshot: newest seq of the history when it was taken
}

// Hub is a simple in-memory pub/sub broadcaster for Events. The zero value is not usable;
// construct with NewHub. Publish never blocks: a slow/full subscriber simply misses events
// (the GUI resyncs periodically via a full snapshot, so this is safe to drop).
type Hub struct {
	mu   sync.Mutex
	subs map[int]chan Event
	next int
}

// NewHub creates an empty Hub.
func NewHub() *Hub {
	return &Hub{subs: make(map[int]chan Event)}
}

// Subscribe registers a new subscriber with the given channel buffer size and returns the
// channel to receive events on plus an unsubscribe function. Call unsubscribe exactly once
// when done (e.g. when the SSE client disconnects).
func (h *Hub) Subscribe(buf int) (<-chan Event, func()) {
	h.mu.Lock()
	id := h.next
	h.next++
	ch := make(chan Event, buf)
	h.subs[id] = ch
	h.mu.Unlock()

	unsubscribe := func() {
		h.mu.Lock()
		delete(h.subs, id)
		h.mu.Unlock()
	}
	return ch, unsubscribe
}

// Publish sends e to every current subscriber without blocking; subscribers whose buffer
// is full do not receive e (dropped, not queued).
func (h *Hub) Publish(e Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, ch := range h.subs {
		select {
		case ch <- e:
		default:
		}
	}
}
