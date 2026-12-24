package wsclient

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

func TestRv2ConnectReturnsPromptlyOnClose(t *testing.T) {
	c := NewClient("ws://127.0.0.1:1/sync", "d1", rvTok, WithBackoff(3*time.Second, 3*time.Second))
	res := make(chan error, 1)
	go func() { res <- c.Connect(context.Background()) }()
	time.Sleep(200 * time.Millisecond)
	c.Close()
	start := time.Now()
	<-res
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Connect returned %v after Close", d)
	}
}

func TestRv2ConnectReturnsWhenClosedDuringHandshake(t *testing.T) {
	got := make(chan struct{})
	url := rvPeer(t, func(n int32, conn *websocket.Conn) {
		_, _, _ = conn.Read(context.Background())
		close(got)
		rvDrain(conn)
	})
	c := NewClient(url, "d1", rvTok)
	res := make(chan error, 1)
	go func() { res <- c.Connect(context.Background()) }()
	<-got
	c.Close()
	select {
	case <-res:
	case <-time.After(3 * time.Second):
		t.Fatal("Connect still blocked 3s after Close")
	}
}

func TestRv2WriteLockIgnoresContext(t *testing.T) {
	url := rvPeer(t, func(n int32, conn *websocket.Conn) {
		rvAuthOK(conn)
		time.Sleep(5 * time.Second) // stops reading
	})
	c := NewClient(url, "d1", rvTok)
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	big := wire.Transaction{Steps: []wire.Step{wire.StepInsert{Table: "t", Doc: wire.Object{"s": wire.String(strings.Repeat("x", 30<<20))}}}}
	go func() { _, _ = c.Mutate(context.Background(), big, "") }()
	time.Sleep(time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	done := make(chan error, 1)
	go func() { _, err := c.Mutate(ctx, txnDelete("t", "a"), ""); done <- err }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		c.Close()
		t.Fatalf("Mutate with a 200ms ctx still blocked after %v", time.Since(start))
	}
	c.Close()
}
