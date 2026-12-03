package app

import (
	"errors"
	"net"
	"testing"
	"time"
)

type memoryListener struct {
	next chan net.Conn
	done chan struct{}
}

func (l *memoryListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.next:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}
func (l *memoryListener) Close() error   { close(l.done); return nil }
func (l *memoryListener) Addr() net.Addr { return nil }

func TestBoundedListenerReleasesWaitersOnShutdown(t *testing.T) {
	inner := &memoryListener{make(chan net.Conn, 1), make(chan struct{})}
	ln := limitListener(inner, 1)
	local, peer := net.Pipe()
	defer peer.Close()
	inner.next <- local
	first, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	stopped := make(chan error, 1)
	go func() { _, err := ln.Accept(); stopped <- err }()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-stopped:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("accept hung during shutdown")
	}
}
