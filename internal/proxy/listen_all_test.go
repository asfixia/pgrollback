package proxy

import (
	"net"
	"strconv"
	"testing"
	"time"
)

// "localhost" must accept on IPv4 and IPv6 loopback: a client that tries ::1 first must not wait for a refusal.
func TestListenAllLocalhostAcceptsBothLoopbacks(t *testing.T) {
	l, err := listenAll("localhost", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	port := l.Addr().(*net.TCPAddr).Port
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	for _, ip := range []string{"127.0.0.1", "::1"} {
		if ip == "::1" {
			if probe, err := net.Listen("tcp", "[::1]:0"); err != nil {
				t.Log("IPv6 loopback unavailable on this machine; skipping ::1")
				continue
			} else {
				_ = probe.Close()
			}
		}
		start := time.Now()
		c, err := net.DialTimeout("tcp", net.JoinHostPort(ip, strconv.Itoa(port)), time.Second)
		if err != nil {
			t.Fatalf("dial %s: %v", ip, err)
		}
		_ = c.Close()
		if d := time.Since(start); d > 500*time.Millisecond {
			t.Fatalf("dial %s took %v", ip, d)
		}
	}
}

func TestMultiListenerCloseUnblocksAccept(t *testing.T) {
	l, err := listenAll("localhost", 0)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := l.Accept(); done <- err }()
	_ = l.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Accept returned no error after Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Accept still blocked after Close")
	}
}
