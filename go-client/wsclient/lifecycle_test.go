package wsclient

import (
	"context"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestSecondConnectIsRefused(t *testing.T) {
	fp := newFakePeer(t)
	c := NewClient(wsURL(fp), "d1", rvTok)
	defer c.Close()
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.Connect(context.Background()); err == nil {
		t.Fatal("second Connect on a running client succeeded")
	}
}

func TestFailedConnectCanBeRetried(t *testing.T) {
	fp := newFakePeer(t)
	c := NewClient(wsURL(fp), "d1", rvTok, WithBackoff(time.Hour, time.Hour))
	defer c.Close()
	dead, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.Connect(dead); err == nil {
		t.Fatal("Connect with a cancelled ctx succeeded")
	}
	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("Connect after a failed Connect: %v", err)
	}
}

func TestSilentRedialHandshakeTimesOutAndRetries(t *testing.T) {
	old := handshakeTimeout
	handshakeTimeout = 100 * time.Millisecond
	t.Cleanup(func() { handshakeTimeout = old })
	third := make(chan struct{})
	url := rvPeer(t, func(n int32, conn *websocket.Conn) {
		switch n {
		case 1:
			rvAuthOK(conn)
			return // drop
		case 3:
			close(third)
		}
		rvDrain(conn) // never answers auth
	})
	c := NewClient(url, "d1", rvTok, WithBackoff(10*time.Millisecond, 10*time.Millisecond))
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Close first, so no manager goroutine reads handshakeTimeout at cleanup
	defer c.Close()
	select {
	case <-third:
	case <-time.After(2 * time.Second):
		t.Fatal("a silent redial handshake was never abandoned")
	}
}
