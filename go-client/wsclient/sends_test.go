package wsclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// stalledPeer authenticates and then stops reading.
func stalledPeer(t *testing.T) string {
	release := make(chan struct{})
	url := rvPeer(t, func(_ int32, conn *websocket.Conn) {
		rvAuthOK(conn)
		<-release
	})
	t.Cleanup(func() { close(release) })
	return url
}

func TestOwnStalledWriteHonorsCallerDeadline(t *testing.T) {
	c := NewClient(stalledPeer(t), "d1", rvTok)
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// raw bytes: encoding a frame this large would dominate the timing
	frame := bytes.Repeat([]byte{'x'}, 30<<20)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.writeFrame(ctx, frame) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("send outlived its caller's deadline while writing")
	}
}

func TestAbandonedAwaitDropsItsReplyEntry(t *testing.T) {
	fp := newFakePeer(t)
	c, _ := newConnectedClient(t, fp)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := c.Mutate(ctx, txnDelete("t", "a"), ""); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	c.subsMu.Lock()
	defer c.subsMu.Unlock()
	if len(c.replies) != 0 {
		t.Fatalf("pending replies left: %d", len(c.replies))
	}
}

func TestHandlesShareOneQueryAndKeepTheirOwnChannel(t *testing.T) {
	fp := newFakePeer(t)
	c, conn := newConnectedClient(t, fp)
	q := wire.Query{Table: "items"}
	a, err := c.Subscribe(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	var f struct{ QueryID string }
	_ = json.Unmarshal(fp.nextFrame(t, "subscribe"), &f)
	push := func(v string) {
		upd, _ := json.Marshal(wire.ServerQueryUpdate{QueryID: f.QueryID, Result: wire.String(v)})
		_ = conn.Write(context.Background(), websocket.MessageText, upd)
	}
	want := func(s *Subscription, v string) {
		t.Helper()
		for {
			snap := nextSnapshot(t, s)
			if snap.Kind == SnapshotPending {
				continue
			}
			if snap.Kind != SnapshotValue || snap.Value != wire.String(v) {
				t.Fatalf("snapshot = %+v, want %q", snap, v)
			}
			return
		}
	}
	push("v1")
	want(a, "v1")
	b, err := c.Subscribe(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	want(b, "v1")
	push("v2")
	want(a, "v2")
	want(b, "v2")
	a.Close()
	a.Close() // a second Close must not release b's reference
	push("v3")
	want(b, "v3")
	b.Close()
	_ = fp.nextFrame(t, "unsubscribe")
}

func TestFailedJoinIsNotRemembered(t *testing.T) {
	c := NewClient("ws://127.0.0.1:1", "d1", rvTok)
	defer c.Close()
	if err := c.JoinPresence(context.Background(), "r", wire.Object{}); err == nil {
		t.Fatal("join without a connection succeeded")
	}
	c.presenceMu.Lock()
	defer c.presenceMu.Unlock()
	if len(c.presenceJoins) != 0 {
		t.Fatalf("failed join would be replayed: %v", c.presenceJoins)
	}
}

func TestFailedRejoinKeepsTheMemberList(t *testing.T) {
	fp := newFakePeer(t)
	c, conn := newConnectedClient(t, fp)
	lists := make(chan []wire.PresenceMember, 8)
	c.OnPresence(func(_ string, m []wire.PresenceMember) { lists <- m })
	push := func(msg wire.ServerMessage) []wire.PresenceMember {
		t.Helper()
		b, err := json.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.Write(context.Background(), websocket.MessageText, b)
		select {
		case m := <-lists:
			return m
		case <-time.After(2 * time.Second):
			t.Fatal("no presence callback")
			return nil
		}
	}
	member := func(id string) wire.PresenceMember {
		return wire.PresenceMember{ConnectionID: id, User: wire.AuthedUser{Kind: wire.UserKindMachine}, State: wire.Object{}}
	}
	if err := c.JoinPresence(context.Background(), "r", wire.Object{}); err != nil {
		t.Fatal(err)
	}
	push(wire.ServerPresenceSnapshot{Room: "r", Members: []wire.PresenceMember{member("a"), member("b")}})
	c.writeMu.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := c.JoinPresence(ctx, "r", wire.Object{})
	c.writeMu.Unlock()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("rejoin err = %v", err)
	}
	got := push(wire.ServerPresenceDelta{Room: "r", Seq: 1, Joined: []wire.PresenceMember{member("c")}})
	if len(got) != 3 {
		t.Fatalf("members after a failed re-join: %v", got)
	}
}
