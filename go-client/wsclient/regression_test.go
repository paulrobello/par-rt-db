package wsclient

import (
	"context"
	"encoding/json"
	"errors"
	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

func rvClose(t *testing.T, c *Client, limit time.Duration) {
	t.Helper()
	done := make(chan struct{})
	start := time.Now()
	go func() { c.Close(); close(done) }()
	select {
	case <-done:
		if d := time.Since(start); d > limit {
			t.Fatalf("Close took %v", d)
		}
	case <-time.After(limit):
		t.Fatalf("Close still blocked after %v", limit)
	}
}

func TestRvCloseDuringSilentRedialHandshake(t *testing.T) {
	second := make(chan struct{})
	url := rvPeer(t, func(n int32, conn *websocket.Conn) {
		if n == 1 {
			rvAuthOK(conn)
			return // drop
		}
		_, _, _ = conn.Read(context.Background())
		close(second)
		rvDrain(conn) // never answers auth
	})
	c := NewClient(url, "d1", rvTok, WithBackoff(10*time.Millisecond, 10*time.Millisecond))
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-second
	rvClose(t, c, 5*time.Second)
}

func TestRvCloseDuringBackoff(t *testing.T) {
	failed := make(chan struct{}, 8)
	var calls atomic.Int32
	url := rvPeer(t, func(n int32, conn *websocket.Conn) { rvAuthOK(conn) })
	c := NewClient(url, "d1", func(context.Context) (string, error) {
		if calls.Add(1) > 1 {
			failed <- struct{}{}
			return "", errors.New("token endpoint down")
		}
		return "tk", nil
	}, WithBackoff(4*time.Second, 4*time.Second))
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-failed
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	c.Close()
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Close blocked %v (backoff 4s)", d)
	}
}

func TestRvReconnectStorm(t *testing.T) {
	var auths atomic.Int32
	url := rvPeer(t, func(n int32, conn *websocket.Conn) { rvAuthOK(conn); auths.Add(1) })
	c := NewClient(url, "d1", rvTok, WithBackoff(500*time.Millisecond, 15*time.Second))
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	n := auths.Load()
	c.Close()
	if n > 5 {
		t.Fatalf("%d authenticated connections in 1s with a 500ms base backoff", n)
	}
}

func TestRvLargeQueryUpdate(t *testing.T) {
	var conns atomic.Int32
	url := rvPeer(t, func(n int32, conn *websocket.Conn) {
		conns.Add(1)
		rvAuthOK(conn)
		for {
			_, data, err := conn.Read(context.Background())
			if err != nil {
				return
			}
			var f struct{ Type, QueryID string }
			_ = json.Unmarshal(data, &f)
			if f.Type == "subscribe" {
				upd, _ := json.Marshal(wire.ServerQueryUpdate{QueryID: f.QueryID, Result: wire.String(strings.Repeat("x", 40_000))})
				_ = conn.Write(context.Background(), websocket.MessageText, upd)
			}
		}
	})
	errs := make(chan error, 100000)
	c := NewClient(url, "d1", rvTok, WithErrorHandler(func(e error) {
		select {
		case errs <- e:
		default:
		}
	}))
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	sub, err := c.Subscribe(context.Background(), wire.Query{Table: "items"})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.After(time.Second)
	for {
		select {
		case s := <-sub.Updates():
			if s.Kind == SnapshotValue {
				c.Close()
				return
			}
		case <-deadline:
			n := conns.Load()
			c.Close()
			t.Fatalf("40 KB queryUpdate never delivered; %d connections in 1s; first loss: %v", n, <-errs)
		}
	}
}

func TestRvPresenceRejoinedAfterReconnect(t *testing.T) {
	joins := make(chan int32, 8)
	replayed := make(chan struct{}, 8)
	url := rvPeer(t, func(n int32, conn *websocket.Conn) {
		rvAuthOK(conn)
		for {
			_, data, err := conn.Read(context.Background())
			if err != nil {
				return
			}
			if strings.Contains(string(data), `"type":"presence"`) {
				joins <- n
				if n == 1 {
					return
				}
			}
			if n == 2 && strings.Contains(string(data), `"type":"subscribe"`) {
				replayed <- struct{}{}
			}
		}
	})
	c := NewClient(url, "d1", rvTok, WithBackoff(10*time.Millisecond, 10*time.Millisecond))
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Subscribe(context.Background(), wire.Query{Table: "items"}); err != nil {
		t.Fatal(err)
	}
	if err := c.JoinPresence(context.Background(), "lobby", wire.Object{}); err != nil {
		t.Fatal(err)
	}
	<-joins
	<-replayed // subscriptions came back on connection 2
	select {
	case <-joins:
	case <-time.After(time.Second):
		t.Fatal("subscription replayed on the new connection, presence room never re-joined")
	}
}

func TestRvFailedSubscribePoisonsDedupe(t *testing.T) {
	fp := newFakePeer(t)
	c := NewClient(wsURL(fp), "d1", rvTok)
	q := wire.Query{Table: "items"}
	if _, err := c.Subscribe(context.Background(), q); err == nil {
		t.Fatal("expected not connected")
	}
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	sub, err := c.Subscribe(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	sent := false
	deadline := time.After(time.Second)
loop:
	for {
		select {
		case f := <-fp.frames:
			sent = sent || strings.Contains(string(f), `"type":"subscribe"`)
		case <-deadline:
			break loop
		}
	}
	sub.Close()
	sub.mu.Lock()
	refs, closed := sub.refs, sub.closed
	sub.mu.Unlock()
	if !sent || !closed {
		t.Fatalf("Subscribe returned nil error; subscribe frame sent=%v; after Close: closed=%v refs=%d", sent, closed, refs)
	}
}

func TestRvCancelledCallKillsSharedSocket(t *testing.T) {
	fp := newFakePeer(t)
	c, _ := newConnectedClient(t, fp)
	healthy := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err := c.Mutate(ctx, txnDelete("items", "a"), "")
		healthy <- err
	}()
	_ = fp.nextFrame(t, "mutate")
	dead, cancel := context.WithCancel(context.Background())
	cancel()
	for i := 0; i < 50; i++ {
		_, _ = c.Mutate(dead, txnDelete("items", "b"), "")
	}
	if err := <-healthy; errors.Is(err, ErrConnectionLost) {
		t.Fatalf("another caller's cancelled ctx failed a healthy call: %v", err)
	}
}

func TestRvSilentPeerDetected(t *testing.T) {
	fp := newFakePeer(t) // never answers ping
	c := NewClient(wsURL(fp), "d1", rvTok, WithHeartbeat(20*time.Millisecond), WithBackoff(10*time.Millisecond, 10*time.Millisecond))
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = fp.waitAuth(t)
	select {
	case <-fp.auths:
	case <-time.After(time.Second):
		t.Fatal("50 heartbeats without a pong: connection still considered live")
	}
}

func TestRvClientCloseEndsUpdates(t *testing.T) {
	fp := newFakePeer(t)
	c, _ := newConnectedClient(t, fp)
	q := wire.Query{Table: "items"}
	sub, err := c.Subscribe(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	_, again := c.Subscribe(context.Background(), q)
	done := make(chan struct{})
	go func() {
		for range sub.Updates() {
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("range over Updates() still blocked after Client.Close; identical Subscribe on the closed client err=%v", again)
	}
}

func TestRvSubscribeRacesLastClose(t *testing.T) {
	fp := newFakePeer(t)
	c, _ := newConnectedClient(t, fp)
	q := wire.Query{Table: "items"}
	s1, err := c.Subscribe(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	c.writeMu.Lock() // stands in for a slow unsubscribe write
	closed := make(chan struct{})
	go func() { s1.Close(); close(closed) }()
	for {
		s1.mu.Lock()
		d := s1.closed
		s1.mu.Unlock()
		if d {
			break
		}
		time.Sleep(time.Millisecond)
	}
	got := make(chan *Subscription, 1)
	go func() { s, _ := c.Subscribe(context.Background(), q); got <- s }()
	time.Sleep(100 * time.Millisecond)
	c.writeMu.Unlock()
	<-closed
	s2 := <-got
	s2.mu.Lock()
	defer s2.mu.Unlock()
	if s2.closed {
		t.Fatal("Subscribe returned nil error and an already closed handle")
	}
}

func TestAReplyThatCannotBeDecodedFailsItsCall(t *testing.T) {
	frames, conns := make(chan map[string]any, 16), make(chan *websocket.Conn, 4)
	c := r8Connect(t, r8Recorder(t, frames, conns), WithHeartbeat(0))
	defer c.Close()
	conn := r8Next(t, conns)
	// the ceiling only catches a hang
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	send := func(v map[string]any) {
		data, _ := json.Marshal(v)
		_ = conn.Write(ctx, websocket.MessageText, data)
	}
	sub, err := c.Subscribe(ctx, wire.Query{Table: "items"})
	if err != nil {
		t.Fatal(err)
	}
	qid := r8Next(t, frames)["queryId"]
	failure := map[string]any{"code": "BRAND_NEW_CODE", "message": "why"}
	for _, reply := range []map[string]any{
		{"type": "mutateOk", "results": []any{}},
		{"type": "mutateErr", "error": failure},
	} {
		done := make(chan error, 1)
		go func() {
			_, err := c.Mutate(ctx, wire.Transaction{Steps: []wire.Step{}}, "")
			done <- err
		}()
		reply["mutId"] = r8Next(t, frames)["mutId"]
		send(map[string]any{"type": "brandNewFrame", "mutId": reply["mutId"]})
		reply["newField"] = 1
		send(reply)
		err := <-done
		var rerr *rtdberrors.RtDbError
		if !errors.As(err, &rerr) || rerr.Code != rtdberrors.CodeInternal {
			t.Fatalf("%s: err = %v", reply["type"], err)
		}
		want := "may have been applied"
		if reply["type"] == "mutateErr" {
			want = "BRAND_NEW_CODE: why"
		}
		if !strings.Contains(rerr.Message, want) {
			t.Fatalf("%s: message = %q", reply["type"], rerr.Message)
		}
	}
	send(map[string]any{"type": "subscribeErr", "queryId": qid, "error": failure, "newField": 1})
	for {
		select {
		case snap := <-sub.Updates():
			if snap.Kind == SnapshotError {
				if snap.Err.Message != "BRAND_NEW_CODE: why" {
					t.Fatalf("snapshot %+v", snap.Err)
				}
				return
			}
		case <-ctx.Done():
			t.Fatal("the subscription did not end")
		}
	}
}
