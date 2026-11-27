package proxy

import (
	"context"
	"errors"
	"log"
	"net"
	"strconv"
	"sync"
)

// listenAll binds every address host resolves to ("localhost" = 127.0.0.1 and ::1), like PostgreSQL's
// listen_addresses. net.Listen binds only the first address of a name, and clients that try ::1 first
// (libpq/PDO on Windows) then wait ~2 s for the refused connection on every connect before falling back to IPv4.
// port 0: the first address picks the port and the others reuse it. An extra address that cannot be bound
// (IPv6 disabled) is skipped; only the first one is required.
func listenAll(host string, port int) (net.Listener, error) {
	addrs := []string{host}
	if net.ParseIP(host) == nil && host != "" {
		ips, err := net.DefaultResolver.LookupIPAddr(context.Background(), host)
		if err == nil && len(ips) > 0 {
			addrs = addrs[:0]
			for _, ip := range ips {
				addrs = append(addrs, ip.IP.String())
			}
		}
	}
	first, err := net.Listen("tcp", net.JoinHostPort(addrs[0], strconv.Itoa(port)))
	if err != nil {
		return nil, err
	}
	if len(addrs) == 1 {
		return first, nil
	}
	if tcp, ok := first.Addr().(*net.TCPAddr); ok {
		port = tcp.Port
	}
	listeners := []net.Listener{first}
	for _, a := range addrs[1:] {
		l, err := net.Listen("tcp", net.JoinHostPort(a, strconv.Itoa(port)))
		if err != nil {
			log.Printf("pgrollback: not listening on %s:%d: %v", a, port, err)
			continue
		}
		listeners = append(listeners, l)
	}
	if len(listeners) == 1 {
		return first, nil
	}
	return newMultiListener(listeners), nil
}

type acceptResult struct {
	conn net.Conn
	err  error
}

// multiListener accepts from several listeners as one net.Listener.
type multiListener struct {
	listeners []net.Listener
	conns     chan acceptResult
	done      chan struct{}
	closeOnce sync.Once
}

func newMultiListener(listeners []net.Listener) *multiListener {
	m := &multiListener{listeners: listeners, conns: make(chan acceptResult), done: make(chan struct{})}
	for _, l := range listeners {
		go m.serve(l)
	}
	return m
}

func (m *multiListener) serve(l net.Listener) {
	for {
		c, err := l.Accept()
		select {
		case m.conns <- acceptResult{c, err}:
		case <-m.done:
			if c != nil {
				_ = c.Close()
			}
			return
		}
		if errors.Is(err, net.ErrClosed) {
			return
		}
	}
}

func (m *multiListener) Accept() (net.Conn, error) {
	select {
	case r := <-m.conns:
		return r.conn, r.err
	case <-m.done:
		return nil, &net.OpError{Op: "accept", Net: "tcp", Addr: m.Addr(), Err: net.ErrClosed}
	}
}

func (m *multiListener) Close() error {
	var first error
	m.closeOnce.Do(func() {
		close(m.done)
		for _, l := range m.listeners {
			if err := l.Close(); err != nil && first == nil {
				first = err
			}
		}
	})
	return first
}

func (m *multiListener) Addr() net.Addr { return m.listeners[0].Addr() }
