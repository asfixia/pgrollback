package proxy

import (
	"context"
	"encoding/binary"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

// PostgresCancelRequestCode is the request code of a CancelRequest (sent on a new connection,
// 16 bytes: length, code, process id, secret key).
const PostgresCancelRequestCode = 80877102

const cancelRequestLength = 16

// cancelRegistry maps the BackendKeyData handed to each client connection back to it, so a
// CancelRequest (the "stop" button of psql, pgAdmin, DBeaver) reaches the right query.
type cancelRegistry struct {
	mu    sync.Mutex
	conns map[uint64]*proxyConnection
}

func cancelKeyOf(k pgproto3.BackendKeyData) uint64 {
	return uint64(k.ProcessID)<<32 | uint64(k.SecretKey)
}

func (r *cancelRegistry) register(p *proxyConnection) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.conns == nil {
		r.conns = make(map[uint64]*proxyConnection)
	}
	r.conns[cancelKeyOf(p.cancelKey)] = p
}

func (r *cancelRegistry) unregister(p *proxyConnection) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.conns, cancelKeyOf(p.cancelKey))
}

func (r *cancelRegistry) lookup(k pgproto3.BackendKeyData) *proxyConnection {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.conns[cancelKeyOf(k)]
}

// newCancelKey gives each client connection its own key: the process id is the connection number
// shown in the GUI, the secret is random so another client cannot cancel it by guessing.
func newCancelKey(connNumber uint64) pgproto3.BackendKeyData {
	return pgproto3.BackendKeyData{ProcessID: uint32(connNumber), SecretKey: rand.Uint32()}
}

// handleSixteenByteFrame runs after a first length of 16: a CancelRequest, or the start of a
// (very short) StartupMessage, which is replayed.
func (s *Server) handleSixteenByteFrame(clientConn net.Conn, length int32) {
	code, err := ReadSpecialRequestCode(clientConn)
	if err != nil {
		log.Printf("Error reading request code: %v", err)
		return
	}
	if code != PostgresCancelRequestCode {
		s.processStartupWithReplayedSpecialFrame(clientConn, length, code)
		return
	}
	var key [8]byte
	if _, err := io.ReadFull(clientConn, key[:]); err != nil {
		return
	}
	s.cancelQuery(pgproto3.BackendKeyData{
		ProcessID: binary.BigEndian.Uint32(key[0:4]),
		SecretKey: binary.BigEndian.Uint32(key[4:8]),
	})
}

// cancelQuery forwards the cancel to PostgreSQL when the connection is running a query. Like
// PostgreSQL, a request with an unknown key or for an idle connection is silently ignored. The
// sandbox's PostgreSQL connection is shared, so the cancel stops whatever it runs at that moment:
// this connection's query, or another client's of the same sandbox that it is waiting behind.
func (s *Server) cancelQuery(key pgproto3.BackendKeyData) {
	p := s.cancels.lookup(key)
	if p == nil || !p.executing.Load() {
		return
	}
	session := s.PgRollback.GetSession(p.testID)
	if session == nil || session.DB == nil {
		return
	}
	pgConn := session.DB.backendConnForCancel()
	if pgConn == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := pgConn.CancelRequest(ctx); err != nil {
		log.Printf("[PROXY] cancel request for conn %d failed: %v", key.ProcessID, err)
		return
	}
	log.Printf("[PROXY] cancel request forwarded (testID=%s, conn=%d)", p.testID, key.ProcessID)
}

// suspendedPortal holds the rows an Execute with a row limit has not returned yet. The whole
// result is read from PostgreSQL on the first Execute (the backend connection is shared, so a
// portal cannot stay open on it between client messages); later Executes hand out the rest.
type suspendedPortal struct {
	rows [][][]byte
	tag  []byte
}

// sendPortalRows sends up to maxRows rows (0 = all) of sp, then PortalSuspended when rows remain
// or CommandComplete when the portal is done.
func (p *proxyConnection) sendPortalRows(portal string, sp *suspendedPortal, maxRows uint32) {
	n := len(sp.rows)
	if maxRows > 0 && int(maxRows) < n {
		n = int(maxRows)
	}
	for _, values := range sp.rows[:n] {
		p.backend.Send(&pgproto3.DataRow{Values: values})
	}
	sp.rows = sp.rows[n:]
	if len(sp.rows) > 0 {
		if p.suspendedPortals == nil {
			p.suspendedPortals = make(map[string]*suspendedPortal)
		}
		p.suspendedPortals[portal] = sp
		p.backend.Send(&pgproto3.PortalSuspended{})
	} else {
		delete(p.suspendedPortals, portal)
		p.backend.Send(&pgproto3.CommandComplete{CommandTag: sp.tag})
	}
	p.backend.Flush()
}

// dropSuspendedPortal forgets a portal's pending rows (portal closed or redefined).
func (p *proxyConnection) dropSuspendedPortal(portal string) {
	delete(p.suspendedPortals, portal)
}

// dropSuspendedPortalsAtSync ends the portals the way PostgreSQL does: a Sync outside a
// transaction block ends the implicit transaction, and every portal with it.
func (p *proxyConnection) dropSuspendedPortalsAtSync() {
	if p.GetUserOpenTransactionCount() == 0 {
		p.suspendedPortals = nil
	}
}
