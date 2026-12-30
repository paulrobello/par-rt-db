package wsclient

import (
	"context"
	"testing"
	"time"

	"github.com/coder/websocket"
	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// hang only catches a stuck test.
const hang = 60 * time.Second

func retryFrame(t *testing.T, frames chan map[string]any, kind string) string {
	t.Helper()
	select {
	case m := <-frames:
		if m["type"] != kind {
			t.Fatalf("frame = %v, want %s", m, kind)
		}
		id, _ := m["queryId"].(string)
		return id
	case <-time.After(hang):
		t.Fatalf("no %s frame", kind)
		return ""
	}
}

func retrySnapshot(t *testing.T, s *Subscription) Snapshot {
	t.Helper()
	select {
	case snap := <-s.Updates():
		return snap
	case <-time.After(hang):
		t.Fatal("no snapshot")
		return Snapshot{}
	}
}

func refuse(code rtdberrors.ErrorCode, id string) wire.ServerSubscribeErr {
	return wire.ServerSubscribeErr{QueryID: id, Error: wire.ErrorEnvelope{Code: string(code), Message: "x"}}
}

func TestATransientSubscribeErrIsRetried(t *testing.T) {
	frames, conns := make(chan map[string]any, 16), make(chan *websocket.Conn, 4)
	c := r8Connect(t, r8Recorder(t, frames, conns), WithBackoff(20*time.Millisecond, 100*time.Millisecond), WithHeartbeat(0))
	defer c.Close()
	conn := r8Next(t, conns)
	sub, err := c.Subscribe(context.Background(), wire.Query{Table: "items"})
	if err != nil {
		t.Fatal(err)
	}
	if snap := retrySnapshot(t, sub); snap.Kind != SnapshotPending {
		t.Fatalf("snapshot %+v", snap)
	}
	id := retryFrame(t, frames, "subscribe")
	for _, code := range []rtdberrors.ErrorCode{rtdberrors.CodeRateLimited, rtdberrors.CodeInternal, rtdberrors.CodeOverloaded} {
		r8Send(conn, refuse(code, id))
		if got := retryFrame(t, frames, "subscribe"); got != id {
			t.Fatalf("%s: retried as %s, want %s", code, got, id)
		}
	}
	r8Send(conn, wire.ServerQueryUpdate{QueryID: id, Result: wire.Array{}})
	// nothing was delivered for the refusals
	if snap := retrySnapshot(t, sub); snap.Kind != SnapshotValue {
		t.Fatalf("snapshot %+v", snap)
	}
}

func TestUnsubscribeCancelsAPendingRetry(t *testing.T) {
	frames, conns := make(chan map[string]any, 16), make(chan *websocket.Conn, 4)
	c := r8Connect(t, r8Recorder(t, frames, conns), WithBackoff(200*time.Millisecond, time.Second), WithHeartbeat(0))
	defer c.Close()
	conn := r8Next(t, conns)
	ctx := context.Background()
	first, err := c.Subscribe(ctx, wire.Query{Table: "a"})
	if err != nil {
		t.Fatal(err)
	}
	a := retryFrame(t, frames, "subscribe")
	other, err := c.Subscribe(ctx, wire.Query{Table: "b"})
	if err != nil {
		t.Fatal(err)
	}
	b := retryFrame(t, frames, "subscribe")
	r8Send(conn, refuse(rtdberrors.CodeRateLimited, a))
	// an answered frame proves the client has handled the refusal before Close
	r8Send(conn, wire.ServerQueryUpdate{QueryID: b, Result: wire.Array{}})
	retrySnapshot(t, other)
	retrySnapshot(t, other)
	first.Close()
	// a's retry may have left before the close, on a stalled machine
	for unsubscribed := false; !unsubscribed; {
		select {
		case m := <-frames:
			if m["queryId"] != a || (m["type"] != "subscribe" && m["type"] != "unsubscribe") {
				t.Fatalf("frame = %v, want a's unsubscribe", m)
			}
			unsubscribed = m["type"] == "unsubscribe"
		case <-time.After(hang):
			t.Fatal("no unsubscribe frame")
		}
	}
	// b's second retry is due well after a's would have been
	for range 2 {
		r8Send(conn, refuse(rtdberrors.CodeRateLimited, b))
		if got := retryFrame(t, frames, "subscribe"); got != b {
			t.Fatalf("a closed subscription was retried: %s", got)
		}
	}
}
