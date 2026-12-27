package wsclient

// Regression tests for adversarial round 8.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// r8Read returns the next client frame decoded as an object, or nil once the
// connection is gone.
func r8Read(conn *websocket.Conn) map[string]any {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, data, err := conn.Read(ctx)
	if err != nil {
		return nil
	}
	var m map[string]any
	_ = json.Unmarshal(data, &m)
	return m
}

func r8Send(conn *websocket.Conn, msg wire.ServerMessage) {
	data, _ := json.Marshal(msg)
	_ = conn.Write(context.Background(), websocket.MessageText, data)
}

func r8Connect(t *testing.T, url string, opts ...Option) *Client {
	t.Helper()
	c := NewClient(url, "d1", rvTok, opts...)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// C21: a refused request must surface the server's error.
func TestRefusedRepliesSurfaceTheServerError(t *testing.T) {
	denied := wire.ErrorEnvelope{Code: string(rtdberrors.CodeForbidden), Message: "no"}
	url := rvPeer(t, func(_ int32, conn *websocket.Conn) {
		rvAuthOK(conn)
		for m := r8Read(conn); m != nil; m = r8Read(conn) {
			if id, ok := m["scheduleId"].(string); ok {
				r8Send(conn, wire.ServerScheduleErr{ScheduleID: id, Error: denied})
			}
			if id, ok := m["workflowId"].(string); ok {
				r8Send(conn, wire.ServerStartWorkflowErr{WorkflowID: id, Error: denied})
			}
		}
	})
	c := r8Connect(t, url)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for name, call := range map[string]func() error{
		"listSchedules":  func() error { _, err := c.ListSchedules(ctx); return err },
		"listWorkflows":  func() error { _, err := c.ListWorkflows(ctx, nil); return err },
		"cancelWorkflow": func() error { _, err := c.CancelWorkflow(ctx, "w"); return err },
		"signalWorkflow": func() error { _, err := c.SignalWorkflow(ctx, "w", "s", nil); return err },
	} {
		var re *rtdberrors.RtDbError
		if err := call(); !errors.As(err, &re) || re.Code != rtdberrors.CodeForbidden {
			t.Errorf("%s: err = %v, want FORBIDDEN", name, err)
		}
	}
}

// A reply of the wrong kind is an error, never an empty success.
func TestWrongReplyKindIsAnError(t *testing.T) {
	url := rvPeer(t, func(_ int32, conn *websocket.Conn) {
		rvAuthOK(conn)
		for m := r8Read(conn); m != nil; m = r8Read(conn) {
			id, _ := m["scheduleId"].(string)
			r8Send(conn, wire.ServerScheduleOk{ScheduleID: id, ID: "j"})
		}
	})
	c := r8Connect(t, url)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := c.ListSchedules(ctx); err == nil {
		t.Fatal("listSchedules returned (nil, nil)")
	}
}

// C7: a zero heartbeat disables pings instead of panicking.
func TestZeroHeartbeatDisablesPings(t *testing.T) {
	frames := make(chan string, 8)
	url := rvPeer(t, func(_ int32, conn *websocket.Conn) {
		rvAuthOK(conn)
		for m := r8Read(conn); m != nil; m = r8Read(conn) {
			kind, _ := m["type"].(string)
			frames <- kind
		}
	})
	c := r8Connect(t, url, WithHeartbeat(0))
	select {
	case kind := <-frames:
		t.Fatalf("unexpected %s frame", kind)
	case <-time.After(100 * time.Millisecond):
	}
	if c.current() == nil {
		t.Fatal("session dropped")
	}
}

// C2: a frame over the server's 64 KiB cap is refused locally and leaves
// nothing registered that a redial would replay.
func TestOversizeFramesAreRefusedLocally(t *testing.T) {
	frames := make(chan string, 16)
	url := rvPeer(t, func(_ int32, conn *websocket.Conn) {
		rvAuthOK(conn)
		conn.SetReadLimit(1 << 20)
		for m := r8Read(conn); m != nil; m = r8Read(conn) {
			kind, _ := m["type"].(string)
			frames <- kind
		}
	})
	c := r8Connect(t, url)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	huge := strings.Repeat("é", 40<<10) // 40 Ki runes, 80 KiB
	hugeState := wire.String(huge)
	small := wire.String("s")
	if err := c.JoinPresence(ctx, "lobby", small); err != nil {
		t.Fatal(err)
	}
	calls := map[string]func() error{
		"subscribe":      func() error { _, err := c.Subscribe(ctx, wire.Query{Table: huge}); return err },
		"watchChanges":   func() error { _, err := c.WatchChanges(ctx, FeedOptions{Tables: []string{huge}}); return err },
		"joinPresence":   func() error { return c.JoinPresence(ctx, "other", hugeState) },
		"updatePresence": func() error { return c.UpdatePresence(ctx, "lobby", hugeState, nil) },
		"mutate":         func() error { _, err := c.Mutate(ctx, txnDelete("t", huge), ""); return err },
	}
	for name, call := range calls {
		var re *rtdberrors.RtDbError
		if err := call(); !errors.As(err, &re) || re.Code != rtdberrors.CodeBadRequest {
			t.Errorf("%s: err = %v, want BAD_REQUEST", name, err)
		}
	}
	if len(c.liveQueries()) != 0 || len(c.replies) != 0 || len(c.feeds) != 0 {
		t.Errorf("left registered: %d queries, %d replies, %d feeds", len(c.liveQueries()), len(c.replies), len(c.feeds))
	}
	c.presenceMu.Lock()
	if _, ok := c.presenceJoins["other"]; ok || c.presenceJoins["lobby"] != small {
		t.Errorf("presence cache holds a refused state")
	}
	c.presenceMu.Unlock()
	if kind := <-frames; kind != "presence" {
		t.Errorf("first frame = %s", kind)
	}
	select {
	case kind := <-frames:
		t.Errorf("oversize %s frame reached the server", kind)
	case <-time.After(100 * time.Millisecond):
	}
}

// C2: an auth frame that cannot be delivered ends the client instead of being
// retried forever.
func TestOversizeAuthFrameIsNotRetried(t *testing.T) {
	url := rvPeer(t, func(_ int32, conn *websocket.Conn) { rvDrain(conn) })
	c := NewClient(url, "d1", func(context.Context) (string, error) {
		return strings.Repeat("t", 70<<10), nil
	}, WithBackoff(time.Millisecond, time.Millisecond))
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := c.Connect(ctx)
	var ae *AuthError
	if !errors.As(err, &ae) || ctx.Err() != nil {
		t.Fatalf("err = %v, want an immediate *AuthError", err)
	}
}

// r8Subscribes reports the subscribe frames each connection receives, and
// answers each one with script's result.
func r8Recorder(t *testing.T, frames chan map[string]any, conns chan *websocket.Conn) string {
	t.Helper()
	return rvPeer(t, func(_ int32, conn *websocket.Conn) {
		rvAuthOK(conn)
		conns <- conn
		for m := r8Read(conn); m != nil; m = r8Read(conn) {
			frames <- m
		}
	})
}

func r8Next[T any](t *testing.T, ch chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatal("nothing arrived")
		var zero T
		return zero
	}
}

func r8Snapshot(t *testing.T, s *Subscription, kind SnapshotKind) {
	t.Helper()
	for {
		select {
		case snap := <-s.Updates():
			if snap.Kind == kind {
				return
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("no snapshot of kind %d", kind)
		}
	}
}

// C4: a failed subscription must not answer later Subscribes from its cache.
func TestSubscribeAfterAnErrorReachesTheServer(t *testing.T) {
	frames, conns := make(chan map[string]any, 16), make(chan *websocket.Conn, 4)
	c := r8Connect(t, r8Recorder(t, frames, conns))
	conn := r8Next(t, conns)
	ctx := context.Background()
	q := wire.Query{Table: "items"}
	first, err := c.Subscribe(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	id, _ := r8Next(t, frames)["queryId"].(string)
	r8Send(conn, wire.ServerSubscribeErr{QueryID: id, Error: wire.ErrorEnvelope{Code: string(rtdberrors.CodeRateLimited), Message: "slow down"}})
	r8Snapshot(t, first, SnapshotError)

	second, err := c.Subscribe(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	m := r8Next(t, frames)
	if m["type"] != "subscribe" || m["queryId"] == id {
		t.Fatalf("frame = %v, want a fresh subscribe", m)
	}
	// closing the failed handle must leave the new query registered
	first.Close()
	if _, ok := <-first.Updates(); ok {
		t.Fatal("failed handle still open")
	}
	third, err := c.Subscribe(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	if third.queryID != second.queryID {
		t.Fatal("closing the failed handle unregistered its successor")
	}
}

// C4: the failed query's handles still close with the client.
func TestFailedSubscriptionClosesWithTheClient(t *testing.T) {
	frames, conns := make(chan map[string]any, 16), make(chan *websocket.Conn, 4)
	c := r8Connect(t, r8Recorder(t, frames, conns))
	conn := r8Next(t, conns)
	sub, err := c.Subscribe(context.Background(), wire.Query{Table: "items"})
	if err != nil {
		t.Fatal(err)
	}
	id, _ := r8Next(t, frames)["queryId"].(string)
	r8Send(conn, wire.ServerSubscribeErr{QueryID: id, Error: wire.ErrorEnvelope{Code: "INTERNAL", Message: "x"}})
	r8Snapshot(t, sub, SnapshotError)
	_ = c.Close()
	for range sub.Updates() {
	}
}

// C23: a feed closed after the replay listed it is not reopened.
func TestClosedFeedIsNotResubscribed(t *testing.T) {
	frames, conns := make(chan map[string]any, 16), make(chan *websocket.Conn, 4)
	c := r8Connect(t, r8Recorder(t, frames, conns))
	f, err := c.WatchChanges(context.Background(), FeedOptions{})
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	if frame := f.replayFrame(); frame != nil {
		t.Fatalf("closed feed resubscribed: %s", frame)
	}
}

func r8Member(id string) wire.PresenceMember {
	return wire.PresenceMember{ConnectionID: id, User: wire.AuthedUser{Kind: wire.UserKindMachine}, State: wire.Null{}}
}

// C3: a refused presence update is reported and keeps the room; a refused join
// is reported and ends it.
func TestPresenceErrorsAreReported(t *testing.T) {
	frames, conns := make(chan map[string]any, 16), make(chan *websocket.Conn, 4)
	c := r8Connect(t, r8Recorder(t, frames, conns), WithBackoff(10*time.Millisecond, 10*time.Millisecond))
	conn := r8Next(t, conns)
	type roomErr struct {
		room string
		code rtdberrors.ErrorCode
	}
	errs := make(chan roomErr, 4)
	lists := make(chan int, 4)
	c.OnPresence(func(_ string, members []wire.PresenceMember) { lists <- len(members) })
	c.OnPresenceError(func(room string, err *rtdberrors.RtDbError) { errs <- roomErr{room, err.Code} })
	ctx := context.Background()
	for _, room := range []string{"kept", "refused"} {
		if err := c.JoinPresence(ctx, room, wire.String("s")); err != nil {
			t.Fatal(err)
		}
		r8Next(t, frames)
	}
	refuse := func(room string, code rtdberrors.ErrorCode) {
		r8Send(conn, wire.ServerPresenceErr{Room: room, Error: wire.ErrorEnvelope{Code: string(code), Message: "no"}})
		if got := r8Next(t, errs); got != (roomErr{room, code}) {
			t.Fatalf("error = %+v", got)
		}
	}
	r8Send(conn, wire.ServerPresenceSnapshot{Room: "kept", Members: []wire.PresenceMember{r8Member("1")}})
	r8Next(t, lists)
	refuse("kept", rtdberrors.CodeRateLimited)
	refuse("refused", rtdberrors.CodeForbidden)
	r8Send(conn, wire.ServerPresenceDelta{Room: "kept", Seq: 1, Joined: []wire.PresenceMember{r8Member("2")}})
	if n := r8Next(t, lists); n != 2 {
		t.Fatalf("members after a refused update = %d", n)
	}
	_ = conn.CloseNow()
	r8Next(t, conns)
	if room := r8Next(t, frames)["room"]; room != "kept" {
		t.Fatalf("rejoined %v", room)
	}
	select {
	case m := <-frames:
		t.Fatalf("refused join replayed: %v", m)
	case <-time.After(100 * time.Millisecond):
	}
}

// C1: a replay larger than the server's frame limit is paced, so the session
// survives it. The server here allows 200 frames per 400 ms.
func TestLargeReplayIsPacedUnderTheRateLimit(t *testing.T) {
	const subs, serverLimit = 420, 200
	const serverWindow = 400 * time.Millisecond
	type result struct {
		order []string
		pings int
	}
	done := make(chan result, 1)
	drop := make(chan struct{})
	var limited, sessions atomic.Int32
	url := rvPeer(t, func(n int32, conn *websocket.Conn) {
		rvAuthOK(conn)
		sessions.Add(1)
		if n == 1 {
			go rvDrain(conn)
			<-drop
			return
		}
		var arrivals []time.Time
		var res result
		for m := r8Read(conn); m != nil; m = r8Read(conn) {
			now := time.Now()
			for len(arrivals) > 0 && now.Sub(arrivals[0]) >= serverWindow {
				arrivals = arrivals[1:]
			}
			if len(arrivals) >= serverLimit {
				limited.Add(1)
				_ = conn.Close(4400, "rate limited")
				return
			}
			arrivals = append(arrivals, now)
			switch kind, _ := m["type"].(string); kind {
			case "ping":
				res.pings++
				r8Send(conn, wire.ServerPong{})
			default:
				res.order = append(res.order, kind)
				if kind == "mutate" {
					done <- res
				}
			}
		}
	})
	c := NewClient(url, "d1", rvTok, WithBackoff(10*time.Millisecond, 10*time.Millisecond), WithHeartbeat(150*time.Millisecond))
	c.replayWindow = 20 * time.Millisecond
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	handles := make([]*Subscription, subs)
	for i := range handles {
		h, err := c.Subscribe(ctx, wire.Query{Table: fmt.Sprintf("t%d", i)})
		if err != nil {
			t.Fatal(err)
		}
		handles[i] = h
	}
	setWindow(c, 500*time.Millisecond)
	close(drop)
	for sessions.Load() < 2 || c.current() == nil {
		time.Sleep(time.Millisecond)
	}
	// a call made during the replay goes out after it, and does not close
	// handles must not block on it
	start := time.Now()
	handles[0].Close()
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Errorf("Close blocked %v behind the replay", d)
	}
	go func() { _, _ = c.Mutate(ctx, txnDelete("t", "a"), "") }()
	select {
	case res := <-done:
		replayed := 0
		for _, kind := range res.order {
			if kind == "subscribe" {
				replayed++
			}
		}
		// the closed handle's replay frame may or may not have gone out first
		if replayed < subs-1 {
			t.Errorf("replayed %d of %d before the mutate", replayed, subs)
		}
		if res.pings == 0 {
			t.Error("no ping during the replay")
		}
	case <-ctx.Done():
		t.Fatalf("no surviving session: rate limited %d times", limited.Load())
	}
	if limited.Load() != 0 || sessions.Load() != 2 {
		t.Errorf("rate limited %d times over %d sessions", limited.Load(), sessions.Load())
	}
}

// C1: a dropped session releases the calls queued behind its replay.
func TestQueuedCallFailsWhenItsSessionDrops(t *testing.T) {
	drop, dropAgain := make(chan struct{}), make(chan struct{})
	url := rvPeer(t, func(n int32, conn *websocket.Conn) {
		rvAuthOK(conn)
		go rvDrain(conn)
		switch n {
		case 1:
			<-drop
		default:
			<-dropAgain
		}
	})
	c := NewClient(url, "d1", rvTok, WithBackoff(10*time.Millisecond, 10*time.Millisecond))
	c.replayWindow = 50 * time.Millisecond
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i := range 160 {
		if _, err := c.Subscribe(context.Background(), wire.Query{Table: fmt.Sprintf("t%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	setWindow(c, time.Hour)
	first := c.current()
	close(drop)
	for tr := c.current(); tr == nil || tr == first; tr = c.current() {
		time.Sleep(time.Millisecond)
	}
	errs := make(chan error, 1)
	go func() { _, err := c.Mutate(context.Background(), txnDelete("t", "a"), ""); errs <- err }()
	select {
	case err := <-errs:
		t.Fatalf("mutate overtook the replay: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(dropAgain)
	if err := r8Next(t, errs); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("err = %v", err)
	}
}

// C1: calls made right after a replay still share the server's window with it.
func TestCallsAfterAReplayStayUnderTheRateLimit(t *testing.T) {
	const serverWindow = 400 * time.Millisecond
	drop, done := make(chan struct{}), make(chan struct{})
	replayed := make(chan struct{})
	var limited, sessions atomic.Int32
	url := rvPeer(t, func(n int32, conn *websocket.Conn) {
		rvAuthOK(conn)
		sessions.Add(1)
		if n == 1 {
			go rvDrain(conn)
			<-drop
			return
		}
		var arrivals []time.Time
		for total := 1; r8Read(conn) != nil; total++ {
			now := time.Now()
			for len(arrivals) > 0 && now.Sub(arrivals[0]) >= serverWindow {
				arrivals = arrivals[1:]
			}
			if len(arrivals) >= 200 {
				limited.Add(1)
				return
			}
			arrivals = append(arrivals, now)
			if total == 140 {
				close(replayed)
			}
			if total == 140+100 {
				close(done)
			}
		}
	})
	c := NewClient(url, "d1", rvTok, WithBackoff(10*time.Millisecond, 10*time.Millisecond), WithHeartbeat(0))
	c.replayWindow = 500 * time.Millisecond
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := range 140 {
		if _, err := c.Subscribe(ctx, wire.Query{Table: fmt.Sprintf("t%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	close(drop)
	for sessions.Load() < 2 || c.current() == nil {
		time.Sleep(time.Millisecond)
	}
	r8Next(t, replayed)
	time.Sleep(50 * time.Millisecond)
	for range 100 {
		go func() { _, _ = c.Mutate(ctx, txnDelete("t", "a"), "") }()
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatalf("not every frame arrived: rate limited %d times", limited.Load())
	}
}

// r8Stalled returns a client whose redialed session has used up its frame
// budget and is waiting for the window, plus that session's frames and socket.
func r8Stalled(t *testing.T, window time.Duration) (*Client, chan map[string]any, *websocket.Conn) {
	t.Helper()
	drop := make(chan struct{})
	frames := make(chan map[string]any, 1024)
	conns := make(chan *websocket.Conn, 4)
	url := rvPeer(t, func(n int32, conn *websocket.Conn) {
		rvAuthOK(conn)
		if n == 1 {
			go rvDrain(conn)
			<-drop
			return
		}
		conns <- conn
		for m := r8Read(conn); m != nil; m = r8Read(conn) {
			frames <- m
		}
	})
	c := NewClient(url, "d1", rvTok, WithBackoff(10*time.Millisecond, 10*time.Millisecond), WithHeartbeat(0))
	// the first session's window stays short so it fills without waiting long
	c.replayWindow = 50 * time.Millisecond
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	c.OnPresence(func(string, []wire.PresenceMember) {})
	for i := range 160 {
		if _, err := c.Subscribe(context.Background(), wire.Query{Table: fmt.Sprintf("t%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	setWindow(c, window)
	close(drop)
	conn := r8Next(t, conns)
	for range frameLimit {
		r8Next(t, frames)
	}
	return c, frames, conn
}

// r8Presence collects the presence and leavePresence frames for room until
// nothing arrives for a while.
func r8Presence(frames chan map[string]any, room string) []string {
	var kinds []string
	for {
		select {
		case m := <-frames:
			if m["room"] == room {
				kind, _ := m["type"].(string)
				kinds = append(kinds, kind)
			}
		case <-time.After(time.Second):
			return kinds
		}
	}
}

func r8Short(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	t.Cleanup(cancel)
	return ctx
}

// C1: a leave that gives up waiting for the window is still delivered.
func TestQueuedLeaveSurvivesItsContext(t *testing.T) {
	c, frames, _ := r8Stalled(t, 700*time.Millisecond)
	c.recordJoin("lobby", wire.String("s"))
	if err := c.LeavePresence(r8Short(t), "lobby"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	if got := r8Presence(frames, "lobby"); !slices.Equal(got, []string{"leavePresence"}) {
		t.Fatalf("frames = %v", got)
	}
}

// C26: the leave that rolls back an abandoned join must not be sent once the
// room has been joined again.
func TestAbandonedJoinDoesNotLeaveItsRetry(t *testing.T) {
	c, frames, _ := r8Stalled(t, 700*time.Millisecond)
	if err := c.JoinPresence(r8Short(t), "lobby", wire.String("s")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	time.Sleep(30 * time.Millisecond)
	if err := c.JoinPresence(context.Background(), "lobby", wire.String("s")); err != nil {
		t.Fatal(err)
	}
	// the replay may send this room's join too; a repeat is idempotent
	if got := r8Presence(frames, "lobby"); len(got) == 0 || slices.Contains(got, "leavePresence") {
		t.Fatalf("frames = %v", got)
	}
}

// C26: a queued seq-gap resync must not rejoin a room left meanwhile.
func TestQueuedResyncDoesNotRejoinALeftRoom(t *testing.T) {
	c, frames, conn := r8Stalled(t, 700*time.Millisecond)
	c.recordJoin("lobby", wire.String("s"))
	for _, seq := range []uint64{1, 3} {
		r8Send(conn, wire.ServerPresenceDelta{Room: "lobby", Seq: seq, Joined: []wire.PresenceMember{r8Member("1")}})
	}
	time.Sleep(50 * time.Millisecond)
	if err := c.LeavePresence(context.Background(), "lobby"); err != nil {
		t.Fatal(err)
	}
	if got := r8Presence(frames, "lobby"); !slices.Equal(got, []string{"leavePresence"}) {
		t.Fatalf("frames = %v", got)
	}
}

// C1: acknowledging a batch does not hold up the next one during a replay.
func TestFeedDeliveryDoesNotWaitForTheReplay(t *testing.T) {
	c, _, conn := r8Stalled(t, time.Hour)
	f := &Feed{id: "f", client: c, out: make(chan FeedBatch, 1), wake: make(chan struct{}, 1),
		done: make(chan struct{}), fin: make(chan struct{})}
	c.feedsMu.Lock()
	c.feeds = map[string]*Feed{"f": f}
	c.feedsMu.Unlock()
	go f.pump()
	for _, seq := range []int64{1, 2, 3} {
		r8Send(conn, wire.ServerFeedEvents{FeedID: "f", FeedEpoch: "e", Head: seq, Ops: []wire.ChangeOp{{Seq: seq, Table: "t", DocID: "a", Kind: "insert", Doc: wire.Null{}, Ts: 1}}})
		select {
		case <-f.Batches():
		case <-time.After(time.Second):
			t.Fatalf("batch %d stuck behind the replay", seq)
		}
	}
}

// setWindow changes the pacing window of the connections made from now on.
func setWindow(c *Client, d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.replayWindow = d
}
