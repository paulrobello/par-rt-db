// go-client/wsclient/client_test.go
package wsclient

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// fakePeer is a scripted in-process /sync server. serveAuth reads the
// first frame, hands it to the test, and replies authOk — Connect blocks
// on the reply, so the read/reply must happen in a goroutine.
type fakePeer struct {
	srv    *httptest.Server
	conns  chan *websocket.Conn
	auths  chan []byte // each connection's auth frame, in order
	frames chan []byte // every received frame, in order (buffered)
	// rejects scripts the reply to successive auth frames: a non-empty entry
	// is an authErr code (or bareAuthClose), anything else (or an exhausted
	// script) is authOk.
	rejects chan string
}

func newFakePeer(t *testing.T) *fakePeer {
	t.Helper()
	fp := &fakePeer{
		conns:  make(chan *websocket.Conn, 8),
		auths:  make(chan []byte, 8),
		frames: make(chan []byte, 32),

		rejects: make(chan string, 8),
	}
	fp.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		fp.conns <- conn
		// Drain frames for the life of the connection so close handshakes
		// echo promptly.
		go func() {
			for {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, data, err := conn.Read(ctx)
				cancel()
				if err != nil {
					return
				}
				select {
				case fp.frames <- data:
				default:
				}
				if strings.Contains(string(data), `"type":"auth"`) {
					fp.auths <- data
					code := ""
					select {
					case code = <-fp.rejects:
					default:
					}
					if code != "" {
						rejectAuth(conn, code)
						return
					}
					ok, _ := json.Marshal(wire.ServerAuthOk{User: wire.AuthedUser{Kind: wire.UserKindMachine}})
					_ = conn.Write(context.Background(), websocket.MessageText, ok)
				}
			}
		}()
	}))
	t.Cleanup(fp.srv.Close)
	return fp
}

func wsURL(fp *fakePeer) string {
	return "ws" + strings.TrimPrefix(fp.srv.URL, "http")
}

// waitAuth takes the next auth frame (blocking with a deadline).
func (fp *fakePeer) waitAuth(t *testing.T) []byte {
	t.Helper()
	select {
	case f := <-fp.auths:
		return f
	case <-time.After(60 * time.Second):
		t.Fatal("peer: no auth frame arrived")
		return nil
	}
}

func TestConnectHandshake(t *testing.T) {
	fp := newFakePeer(t)
	c := NewClient(wsURL(fp), "d1", func(ctx context.Context) (string, error) { return "tk", nil })
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	frame := fp.waitAuth(t)
	if !strings.Contains(string(frame), `"type":"auth"`) {
		t.Fatalf("first frame not auth: %s", frame)
	}
	if !strings.Contains(string(frame), `"db":"d1"`) || !strings.Contains(string(frame), `"protocolVersion":3`) {
		t.Fatalf("auth frame missing db/protocolVersion: %s", frame)
	}
}

func TestSubscribeDedupesByCanonicalQuery(t *testing.T) {
	fp := newFakePeer(t)
	c := NewClient(wsURL(fp), "d1", func(ctx context.Context) (string, error) { return "tk", nil })
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = fp.waitAuth(t)
	q := wire.Query{Table: "items"}
	sub1, err := c.Subscribe(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	defer sub1.Close()
	sub2, err := c.Subscribe(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	if sub1 == sub2 || sub1.queryID != sub2.queryID {
		t.Fatal("identical queries must share one server subscription through separate handles")
	}
	// only ONE subscribe frame at the peer (watch a full second, then count)
	deadline := time.After(1 * time.Second)
	count := 0
	watching := true
	for watching {
		select {
		case data := <-fp.frames:
			if strings.Contains(string(data), `"type":"subscribe"`) {
				count++
			}
		case <-deadline:
			watching = false
		}
	}
	if count != 1 {
		t.Fatalf("expected exactly one subscribe frame, saw %d", count)
	}
	sub2.Close()
	// one handle still held: no unsubscribe frame yet
	select {
	case data := <-fp.frames:
		if strings.Contains(string(data), `"type":"unsubscribe"`) {
			t.Fatal("unsubscribe must wait for the last handle")
		}
	case <-time.After(100 * time.Millisecond):
	}
}

func TestReconnectReplaysAuth(t *testing.T) {
	fp := newFakePeer(t)
	c := NewClient(wsURL(fp), "d1", func(ctx context.Context) (string, error) { return "tk", nil },
		WithBackoff(10*time.Millisecond, 50*time.Millisecond))
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	first := fp.waitAuth(t)
	if !strings.Contains(string(first), `"type":"auth"`) {
		t.Fatalf("first auth missing: %s", first)
	}
	// The peer's per-connection goroutine is now blocked reading; force the
	// socket closed by closing the accepted conn via the conns channel.
	conn1 := <-fp.conns
	_ = conn1.Close(websocket.StatusInternalError, "boom")
	second := fp.waitAuth(t)
	if !strings.Contains(string(second), `"type":"auth"`) {
		t.Fatalf("no re-auth on the new connection: %s", second)
	}
}

func TestSubscribeSendsFrameAndDeliversUpdate(t *testing.T) {
	fp := newFakePeer(t)
	c := NewClient(wsURL(fp), "d1", func(ctx context.Context) (string, error) { return "tk", nil })
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = fp.waitAuth(t)
	conn := <-fp.conns

	sub, err := c.Subscribe(context.Background(), wire.Query{Table: "items"})
	if err != nil {
		t.Fatal(err)
	}
	// Peer: take the subscribe frame from the capture channel, echo a
	// queryUpdate with its queryId.
	var subFrame struct {
		QueryID string `json:"queryId"`
	}
	deadline := time.After(2 * time.Second)
	for subFrame.QueryID == "" {
		select {
		case data := <-fp.frames:
			json.Unmarshal(data, &subFrame)
		case <-deadline:
			t.Fatal("no subscribe frame at the peer")
		}
	}
	upd, _ := json.Marshal(wire.ServerQueryUpdate{
		QueryID: subFrame.QueryID,
		Result:  wire.Object(map[string]wire.JSONValue{"ping": wire.String("pong")}),
	})
	if err := conn.Write(context.Background(), websocket.MessageText, upd); err != nil {
		t.Fatalf("peer write: %v", err)
	}

	defer sub.Close()
	for {
		select {
		case snap := <-sub.Updates():
			if snap.Kind == SnapshotValue {
				obj, ok := snap.Value.(wire.Object)
				if !ok || obj["ping"] != wire.JSONValue(wire.String("pong")) {
					t.Fatalf("update value %v", snap.Value)
				}
				return
			}
			if snap.Kind == SnapshotError {
				t.Fatalf("error snapshot: %v", snap.Err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no value snapshot")
		}
	}
}

// bareAuthClose scripts a 4401 close with no authErr frame ahead of it.
const bareAuthClose = "BARE_4401"

// rejectAuth mirrors the server's reject_handshake: authErr, then 4401 for a
// credential code and 4400 for every other.
func rejectAuth(conn *websocket.Conn, code string) {
	if code == bareAuthClose {
		_ = conn.Close(closeAuthFailed, "")
		return
	}
	frame, _ := json.Marshal(wire.ServerAuthErr{Error: wire.ErrorEnvelope{Code: code, Message: "rejected"}})
	_ = conn.Write(context.Background(), websocket.MessageText, frame)
	status := websocket.StatusCode(4400)
	if code == string(rtdberrors.CodeUnauthorized) || code == string(rtdberrors.CodeForbidden) {
		status = closeAuthFailed
	}
	_ = conn.Close(status, "")
}

// nextFrame returns the next client frame of the given type.
func (fp *fakePeer) nextFrame(t *testing.T, kind string) []byte {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case data := <-fp.frames:
			if strings.Contains(string(data), `"type":"`+kind+`"`) {
				return data
			}
		case <-deadline:
			t.Fatalf("peer: no %s frame arrived", kind)
			return nil
		}
	}
}

func nextSnapshot(t *testing.T, sub *Subscription) Snapshot {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case snap := <-sub.Updates():
			if snap.Kind != SnapshotPending {
				return snap
			}
		case <-deadline:
			t.Fatal("no snapshot")
			return Snapshot{}
		}
	}
}

func TestCredentialAuthErrOnRedialIsTerminal(t *testing.T) {
	for _, tc := range []struct {
		reply string
		code  rtdberrors.ErrorCode
	}{
		{string(rtdberrors.CodeUnauthorized), rtdberrors.CodeUnauthorized},
		{string(rtdberrors.CodeForbidden), rtdberrors.CodeForbidden},
		{bareAuthClose, rtdberrors.CodeUnauthorized},
	} {
		code := tc.code
		t.Run(tc.reply, func(t *testing.T) {
			fp := newFakePeer(t)
			var dials atomic.Int32
			c := NewClient(wsURL(fp), "d1", func(context.Context) (string, error) {
				dials.Add(1)
				return "tk", nil
			}, WithBackoff(10*time.Millisecond, 20*time.Millisecond))
			if err := c.Connect(context.Background()); err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			conn := <-fp.conns
			sub, err := c.Subscribe(context.Background(), wire.Query{Table: "items"})
			if err != nil {
				t.Fatal(err)
			}
			feed, err := c.WatchChanges(context.Background(), FeedOptions{})
			if err != nil {
				t.Fatal(err)
			}
			_ = fp.nextFrame(t, "feedSubscribe")

			fp.rejects <- tc.reply
			_ = conn.CloseNow()

			// The manager goroutine is the only dialer, so its exit proves
			// there is no further attempt.
			exited := make(chan struct{})
			go func() { c.wg.Wait(); close(exited) }()
			select {
			case <-exited:
			case <-time.After(2 * time.Second):
				t.Fatalf("manager still redialing after %s (%d dials)", code, dials.Load())
			}
			if got := dials.Load(); got != 2 {
				t.Fatalf("dials = %d, want 2", got)
			}

			snap := nextSnapshot(t, sub)
			if snap.Kind != SnapshotError || snap.Err.Code != code {
				t.Fatalf("subscription snapshot %+v", snap)
			}
			select {
			case _, open := <-feed.Batches():
				if open {
					t.Fatal("unexpected batch")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("feed did not end")
			}
			var fe *rtdberrors.RtDbError
			if !errors.As(feed.Err(), &fe) || fe.Code != code {
				t.Fatalf("feed error %v", feed.Err())
			}

			// An identical and a new query must both fail, not wait forever.
			var ae *AuthError
			for _, table := range []string{"items", "other"} {
				if _, err := c.Subscribe(context.Background(), wire.Query{Table: table}); !errors.As(err, &ae) {
					t.Fatalf("subscribe %s after rejection: %v", table, err)
				}
			}
			if _, err := c.Mutate(context.Background(), wire.Transaction{}, ""); !errors.As(err, &ae) {
				t.Fatalf("mutate after rejection: %v", err)
			}
			if err := c.Connect(context.Background()); !errors.As(err, &ae) {
				t.Fatalf("connect after rejection: %v", err)
			}
		})
	}
}

func TestTransientAuthErrOnRedialIsRetried(t *testing.T) {
	fp := newFakePeer(t)
	rejected := make(chan error, 8)
	c := NewClient(wsURL(fp), "d1", func(context.Context) (string, error) { return "tk", nil },
		WithBackoff(10*time.Millisecond, 20*time.Millisecond),
		WithErrorHandler(func(err error) {
			var ae *AuthError
			if errors.As(err, &ae) {
				rejected <- err
			}
		}))
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = fp.waitAuth(t)
	conn1 := <-fp.conns
	sub, err := c.Subscribe(context.Background(), wire.Query{Table: "items"})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	_ = fp.nextFrame(t, "subscribe")

	fp.rejects <- string(rtdberrors.CodeRateLimited)
	_ = conn1.CloseNow()

	_ = fp.waitAuth(t) // rejected
	_ = fp.waitAuth(t) // accepted
	<-fp.conns
	conn3 := <-fp.conns
	var replay struct {
		QueryID string `json:"queryId"`
	}
	if err := json.Unmarshal(fp.nextFrame(t, "subscribe"), &replay); err != nil {
		t.Fatal(err)
	}
	upd, _ := json.Marshal(wire.ServerQueryUpdate{QueryID: replay.QueryID, Result: wire.String("back")})
	if err := conn3.Write(context.Background(), websocket.MessageText, upd); err != nil {
		t.Fatal(err)
	}
	if snap := nextSnapshot(t, sub); snap.Kind != SnapshotValue {
		t.Fatalf("snapshot after redial %+v", snap)
	}
	if len(rejected) != 1 {
		t.Fatalf("authErr reports = %d, want 1", len(rejected))
	}
}
