// go-client/wsclient/presence_ttl_test.go
package wsclient

// A re-join keeps what is left of a state's ttl: the join carries null and a
// presenceState follows, because the join frame has no ttl of its own.

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

const ttlWait = 60 * time.Second

// rejoinFrames returns what a re-join sends after a state update.
func rejoinFrames(t *testing.T, ttlMs *uint64, expire, gap bool) []map[string]any {
	t.Helper()
	fp := newFakePeer(t)
	c := NewClient(wsURL(fp), "d1", func(context.Context) (string, error) { return "tk", nil },
		WithBackoff(time.Millisecond, time.Millisecond))
	ctx := context.Background()
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	peer := <-fp.conns
	next := func() map[string]any {
		t.Helper()
		for {
			select {
			case data := <-fp.frames:
				var m map[string]any
				if err := json.Unmarshal(data, &m); err != nil {
					t.Fatal(err)
				}
				if m["type"] != "auth" && m["type"] != "ping" {
					return m
				}
			case <-time.After(ttlWait):
				t.Fatal("no frame")
			}
		}
	}
	if err := c.JoinPresence(ctx, "r", wire.String("start")); err != nil {
		t.Fatal(err)
	}
	next()
	if err := c.UpdatePresence(ctx, "r", wire.String("typing"), ttlMs); err != nil {
		t.Fatal(err)
	}
	next()
	if expire {
		time.Sleep(time.Duration(*ttlMs+20) * time.Millisecond)
	}
	if gap {
		members := make(chan struct{}, 4)
		c.OnPresence(func(string, []wire.PresenceMember) { members <- struct{}{} })
		r8Send(peer, wire.ServerPresenceSnapshot{Room: "r"})
		<-members
		r8Send(peer, wire.ServerPresenceDelta{Room: "r", Seq: 1})
		r8Send(peer, wire.ServerPresenceDelta{Room: "r", Seq: 3})
	} else {
		_ = peer.Close(websocket.StatusGoingAway, "")
	}
	frames := []map[string]any{next()}
	if ttlMs != nil && !expire {
		frames = append(frames, next())
	}
	// A later frame marks the end of the re-join.
	if err := c.LeavePresence(ctx, "r"); err != nil {
		t.Fatal(err)
	}
	for m := next(); m["type"] != "leavePresence"; m = next() {
		frames = append(frames, m)
	}
	return frames
}

func TestRejoinKeepsWhatIsLeftOfATtl(t *testing.T) {
	long, short := uint64(600_000), uint64(50)
	for _, gap := range []bool{false, true} {
		got := rejoinFrames(t, &long, false, gap)
		if len(got) != 2 || got[0]["type"] != "presence" || got[0]["state"] != nil ||
			got[1]["type"] != "presenceState" || got[1]["state"] != "typing" {
			t.Fatalf("gap=%v: %v", gap, got)
		}
		if left, _ := got[1]["ttlMs"].(float64); left < 1 || left > float64(long) {
			t.Fatalf("ttlMs = %v", got[1]["ttlMs"])
		}
	}
	if got := rejoinFrames(t, &short, true, false); len(got) != 1 || got[0]["state"] != nil {
		t.Fatalf("expired: %v", got)
	}
	if got := rejoinFrames(t, nil, false, false); len(got) != 1 || got[0]["state"] != "typing" {
		t.Fatalf("no ttl: %v", got)
	}
}
