// go-client/wsclient/presence_test.go
package wsclient

// Drives the presenceDelta fold + seq-gap resync over the real read pump
// against the fakePeer scripted server: snapshot replaces the baseline,
// contiguous deltas fold, stale duplicates and seq gaps are dropped (a gap
// re-sends the room's join frame so the server's fresh snapshot resyncs).

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

func presenceMember(id, state string) wire.PresenceMember {
	return wire.PresenceMember{
		ConnectionID: id,
		User:         wire.AuthedUser{Kind: wire.UserKindMachine},
		State:        wire.Object{"s": wire.String(state)},
	}
}

func memberStates(t *testing.T, members []wire.PresenceMember) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, m := range members {
		b, err := json.Marshal(m.State)
		if err != nil {
			t.Fatal(err)
		}
		out[m.ConnectionID] = string(b)
	}
	return out
}

// waitForState polls until pred sees the room's current folded members.
func waitForState(t *testing.T, mu *sync.Mutex, got map[string][]wire.PresenceMember, room string, pred func(map[string]string) bool) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		mu.Lock()
		states := memberStates(t, got[room])
		mu.Unlock()
		if pred(states) {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for room %q state, last: %v", room, states)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestPresenceDeltaFoldAndGapResync(t *testing.T) {
	fp := newFakePeer(t)
	c := NewClient(wsURL(fp), "d1", func(ctx context.Context) (string, error) { return "tk", nil })
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = fp.waitAuth(t)

	var mu sync.Mutex
	got := map[string][]wire.PresenceMember{}
	c.OnPresence(func(room string, members []wire.PresenceMember) {
		mu.Lock()
		got[room] = members
		mu.Unlock()
	})

	// Join (records the state for gap resync and resets the baseline); let
	// the join frame land in the peer's drain before counting frames.
	if err := c.JoinPresence(context.Background(), "r", wire.Object{"k": wire.String("v")}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)

	peer := <-fp.conns
	send := func(msg wire.ServerMessage) {
		t.Helper()
		b, err := json.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		if err := peer.Write(context.Background(), websocket.MessageText, b); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Snapshot replaces the member list and resets the seq baseline.
	send(wire.ServerPresenceSnapshot{Room: "r", Members: []wire.PresenceMember{presenceMember("a", "1")}})
	waitForState(t, &mu, got, "r", func(s map[string]string) bool { return len(s) == 1 && s["a"] == `{"s":"1"}` })

	// 2. First delta after a snapshot: any seq accepted (snapshot carries
	// none), joined member folded in.
	send(wire.ServerPresenceDelta{Room: "r", Seq: 5, Joined: []wire.PresenceMember{presenceMember("b", "2")}})
	waitForState(t, &mu, got, "r", func(s map[string]string) bool { return len(s) == 2 && s["b"] == `{"s":"2"}` })

	// 3. Contiguous delta: state change replaces in place.
	send(wire.ServerPresenceDelta{Room: "r", Seq: 6, StateChanged: []wire.PresenceMember{presenceMember("a", "9")}})
	waitForState(t, &mu, got, "r", func(s map[string]string) bool { return s["a"] == `{"s":"9"}` && len(s) == 2 })

	// 4. Stale duplicate (seq 4 <= 6) must be ignored, and 5. a seq gap
	// (9 > 6+1) must NOT apply — instead the room's join frame is re-sent
	// so the server's fresh snapshot resyncs the baseline.
	send(wire.ServerPresenceDelta{Room: "r", Seq: 4, Joined: []wire.PresenceMember{presenceMember("z", "z")}})
	send(wire.ServerPresenceDelta{Room: "r", Seq: 9, Joined: []wire.PresenceMember{presenceMember("q", "q")}})

	// The re-join is the SECOND presence frame at the peer (the first was
	// the test's own JoinPresence above).
	presenceFrames := 0
	deadline := time.After(2 * time.Second)
	for presenceFrames < 2 {
		select {
		case data := <-fp.frames:
			if strings.Contains(string(data), `"type":"presence"`) && strings.Contains(string(data), `"room":"r"`) {
				presenceFrames++
			}
		case <-deadline:
			t.Fatalf("gap did not trigger a re-join; saw %d presence frames", presenceFrames)
		}
	}
	// Give a wrongly-applied gap delta time to (incorrectly) surface.
	time.Sleep(100 * time.Millisecond)
	waitForState(t, &mu, got, "r", func(s map[string]string) bool {
		return len(s) == 2 && s["a"] == `{"s":"9"}` && s["b"] == `{"s":"2"}`
	})

	// 6. Recovery snapshot: replaces and resets the baseline again.
	send(wire.ServerPresenceSnapshot{Room: "r", Members: []wire.PresenceMember{presenceMember("a", "1")}})
	waitForState(t, &mu, got, "r", func(s map[string]string) bool { return len(s) == 1 && s["a"] == `{"s":"1"}` })

	// 7. A delta right after the snapshot is accepted at any seq: left
	// removes by connection id.
	send(wire.ServerPresenceDelta{Room: "r", Seq: 3, Left: []string{"a"}})
	waitForState(t, &mu, got, "r", func(s map[string]string) bool { return len(s) == 0 })
}

// TestPresenceDeltaUnknownRoomIgnored: a delta for a room the client never
// saw a snapshot for must neither deliver nor panic.
func TestPresenceDeltaUnknownRoomIgnored(t *testing.T) {
	fp := newFakePeer(t)
	c := NewClient(wsURL(fp), "d1", func(ctx context.Context) (string, error) { return "tk", nil })
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = fp.waitAuth(t)

	var mu sync.Mutex
	delivered := 0
	c.OnPresence(func(room string, members []wire.PresenceMember) {
		mu.Lock()
		delivered++
		mu.Unlock()
	})
	peer := <-fp.conns
	b, err := json.Marshal(wire.ServerPresenceDelta{Room: "ghost", Seq: 7, Joined: []wire.PresenceMember{presenceMember("x", "x")}})
	if err != nil {
		t.Fatal(err)
	}
	if err := peer.Write(context.Background(), websocket.MessageText, b); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if delivered != 0 {
		t.Fatalf("unknown-room delta must not deliver, got %d callbacks", delivered)
	}
}

// The server cuts the room name a presenceErr echoes to its cap, so a join
// refused for an oversize name is echoed under a shorter one.
func TestCutEchoReportsTheLongerJoin(t *testing.T) {
	frames, conns := make(chan map[string]any, 16), make(chan *websocket.Conn, 4)
	c := r8Connect(t, r8Recorder(t, frames, conns), WithBackoff(10*time.Millisecond, 10*time.Millisecond))
	conn := r8Next(t, conns)
	echo, oversize := strings.Repeat("r", 256), strings.Repeat("r", 300)
	type report struct {
		room string
		err  *rtdberrors.RtDbError
	}
	errs := make(chan report, 4)
	lists := make(chan string, 4)
	c.OnPresenceError(func(room string, err *rtdberrors.RtDbError) { errs <- report{room, err} })
	c.OnPresence(func(room string, _ []wire.PresenceMember) { lists <- room })
	ctx := context.Background()
	// The shorter room joins first, so routing by exact name would report it there.
	for _, room := range []string{echo, oversize} {
		if err := c.JoinPresence(ctx, room, wire.String("s")); err != nil {
			t.Fatal(err)
		}
		r8Next(t, frames)
	}
	r8Send(conn, wire.ServerPresenceErr{Room: echo, Error: wire.ErrorEnvelope{
		Code: string(rtdberrors.CodeBadRequest), Message: "invalid room name",
	}})
	got := r8Next(t, errs)
	if got.room != oversize || got.err.Code != rtdberrors.CodeBadRequest || got.err.Message != "invalid room name" {
		t.Fatalf("error = %+v", got)
	}
	// The shorter room keeps its membership: its list still arrives, and once
	// that later frame is handled no refusal of it has followed.
	r8Send(conn, wire.ServerPresenceSnapshot{Room: echo, Members: []wire.PresenceMember{r8Member("1")}})
	if room := r8Next(t, lists); room != echo {
		t.Fatalf("list for %v", room)
	}
	select {
	case got := <-errs:
		t.Fatalf("the shorter room was refused too: %+v", got)
	default:
	}
	// The connection-wide callback still sees unassociated errors unchanged.
	r8Send(conn, wire.ServerPresenceErr{Room: "other", Error: wire.ErrorEnvelope{
		Code: string(rtdberrors.CodeForbidden), Message: "presence not enabled",
	}})
	r8Send(conn, wire.ServerPresenceSnapshot{Room: echo, Members: []wire.PresenceMember{r8Member("1")}})
	r8Next(t, lists)
	select {
	case got := <-errs:
		if got.room != "other" || got.err.Code != rtdberrors.CodeForbidden {
			t.Fatalf("unassociated error = %+v", got)
		}
	default:
		t.Fatal("unassociated presence error was dropped")
	}
	_ = conn.CloseNow()
	r8Next(t, conns)
	// Only the shorter room is replayed. A subscribe made once that replay has
	// started, so on an up session, marks its end.
	var replayed []string
	marked := false
	for {
		m := r8Next(t, frames)
		switch m["type"] {
		case "presence":
			replayed = append(replayed, m["room"].(string))
		case "subscribe":
			if !slices.Equal(replayed, []string{echo}) {
				t.Fatalf("replayed %v", replayed)
			}
			return
		default:
			t.Fatalf("unexpected frame %v", m)
		}
		if !marked {
			marked = true
			if _, err := c.Subscribe(ctx, wire.Query{Table: "t"}); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// The server refuses a zero ttl on every call, and one that reached the cache
// would be replayed: the re-join then drops the accepted state.
func TestZeroTtlUpdateIsRefusedBeforeTheCache(t *testing.T) {
	frames, conns := make(chan map[string]any, 16), make(chan *websocket.Conn, 4)
	c := r8Connect(t, r8Recorder(t, frames, conns), WithBackoff(10*time.Millisecond, 10*time.Millisecond))
	conn := r8Next(t, conns)
	ctx := context.Background()
	if err := c.JoinPresence(ctx, "r", wire.String("start")); err != nil {
		t.Fatal(err)
	}
	r8Next(t, frames)
	five := uint64(5000)
	if err := c.UpdatePresence(ctx, "r", wire.String("typing"), &five); err != nil {
		t.Fatal(err)
	}
	if m := r8Next(t, frames); m["type"] != "presenceState" {
		t.Fatalf("frame = %v", m)
	}
	zero := uint64(0)
	err := c.UpdatePresence(ctx, "r", wire.String("stale"), &zero)
	var refused *rtdberrors.RtDbError
	if !errors.As(err, &refused) || refused.Code != rtdberrors.CodeBadRequest ||
		refused.Message != "ttl must be positive" {
		t.Fatalf("err = %v", err)
	}
	// Nothing was sent, and the cache is as it was: the next session re-joins
	// with the typing state and the time left of its ttl.
	_ = conn.CloseNow()
	r8Next(t, conns)
	if m := r8Next(t, frames); m["type"] != "presence" || m["state"] != nil {
		t.Fatalf("join = %v", m)
	}
	m := r8Next(t, frames)
	if m["type"] != "presenceState" || m["state"] != "typing" {
		t.Fatalf("state = %v", m)
	}
	if ttl, ok := m["ttlMs"].(float64); !ok || ttl <= 0 || ttl > 5000 {
		t.Fatalf("ttlMs = %v", m["ttlMs"])
	}
}
