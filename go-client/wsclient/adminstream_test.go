// go-client/admin/stream_test.go
package wsclient

// Tests for the /admin/stream mirror (stream.go), against a mock stream:
// an httptest server that upgrades with coder/websocket and pushes frames.
// Covers the rust/ts semantics: unknown-kind frames are skipped, transport
// loss reconnects on backoff, a rejected handshake and a mid-stream 4401
// close are terminal without retry.

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
)

// testStreamKey mirrors the admin package's test key literal.
const testStreamKey = "test-admin-key"

// shortBackoff shrinks the reconnect backoff for the test's duration.
func shortBackoff(t *testing.T) {
	t.Helper()
	oldBase, oldMax := streamBackoffBase, streamBackoffMax
	streamBackoffBase = 2 * time.Millisecond
	streamBackoffMax = 4 * time.Millisecond
	t.Cleanup(func() { streamBackoffBase, streamBackoffMax = oldBase, oldMax })
}

// opFrame builds a wire-shaped op frame.
func opFrame(docID string) string {
	b, _ := json.Marshal(map[string]any{
		"kind": "op",
		"event": map[string]any{
			"db": "d", "table": "items", "docId": docID, "kind": "insert", "ts": 1, "seq": 7, "feedEpoch": "epoch-1",
		},
	})
	return string(b)
}

// streamStub upgrades every request and hands each connection to onConn
// with its 1-based hit count; hits counts upgrades (auth failures included).
func streamStub(t *testing.T, onConn func(conn *websocket.Conn, hits int32)) (*AdminStreamClient, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		onConn(conn, n)
	}))
	t.Cleanup(srv.Close)
	return NewAdminStreamClient(srv.URL, testStreamKey), &hits
}

// writeText pushes one text frame with a 1s budget.
func writeText(conn *websocket.Conn, s string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = conn.Write(ctx, websocket.MessageText, []byte(s))
}

// recvEvent reads one event or fails the test after 2s.
func recvEvent(t *testing.T, ch <-chan AdminStreamEvent) AdminStreamEvent {
	t.Helper()
	select {
	case ev := <-ch:
		return ev
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for a stream event")
		return AdminStreamEvent{}
	}
}

// expectClosed drains the channel until it closes (2s budget).
func expectClosed(t *testing.T, ch <-chan AdminStreamEvent) {
	t.Helper()
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-time.After(2 * time.Second):
			t.Fatal("channel did not close")
		}
	}
}

// skip + reconnect: op, unknown kind, gauges from connection 1 (dropped
// abruptly), then connection 2 replays. The unknown frame must never
// surface, and the stream must continue after the drop.
func TestStreamAdminSkipsUnknownKindsAndReconnects(t *testing.T) {
	shortBackoff(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client, hits := streamStub(t, func(conn *websocket.Conn, hits int32) {
		if hits == 1 {
			writeText(conn, opFrame("doc-1"))
			writeText(conn, `{"kind":"futureKind","x":1}`)
			writeText(conn, `{"kind":"gauges","gauges":{}}`)
			_ = conn.CloseNow() // abrupt transport drop, not a clean close
			return
		}
		writeText(conn, opFrame("doc-2"))
		<-ctx.Done() // hold the connection until the test ends
	})
	ch, err := client.StreamAdmin(ctx, nil, nil)
	if err != nil {
		t.Fatalf("StreamAdmin: %v", err)
	}

	ev := recvEvent(t, ch)
	if ev.Frame == nil || ev.Frame.Event == nil || ev.Frame.Event.DocID != "doc-1" {
		t.Fatalf("expected doc-1 op frame, got %+v", ev)
	}
	ev = recvEvent(t, ch)
	if ev.Frame == nil || ev.Frame.Gauges == nil {
		t.Fatalf("expected gauges frame (unknown kind skipped), got %+v", ev)
	}
	ev = recvEvent(t, ch)
	if ev.Frame == nil || ev.Frame.Event == nil || ev.Frame.Event.DocID != "doc-2" {
		t.Fatalf("expected doc-2 op frame after reconnect, got %+v", ev)
	}
	if n := hits.Load(); n != 2 {
		t.Fatalf("expected exactly 2 connections, got %d", n)
	}

	cancel()
	expectClosed(t, ch)
}

// rejected handshake: 401 on the upgrade returns an UNAUTHORIZED error from
// the call itself, with no retry (one connection attempt only).
func TestStreamAdminRejectedHandshake(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.Error(w, "denied", http.StatusUnauthorized)
	}))
	t.Cleanup(srv.Close)
	client := NewAdminStreamClient(srv.URL, testStreamKey)

	ch, err := client.StreamAdmin(context.Background(), nil, nil)
	if err == nil {
		t.Fatal("expected the rejected handshake to fail the call")
	}
	if ch != nil {
		t.Fatal("expected no channel on a rejected handshake")
	}
	var rtdbErr *rtdberrors.RtDbError
	if !errors.As(err, &rtdbErr) || rtdbErr.Code != rtdberrors.CodeUnauthorized {
		t.Fatalf("expected UNAUTHORIZED, got %v", err)
	}
	if n := hits.Load(); n != 1 {
		t.Fatalf("expected no retry after a rejected handshake, got %d attempts", n)
	}
}

// mid-stream 4401 close: the op frame before the close still delivers, then
// the UNAUTHORIZED terminal error ends the stream with no reconnect.
func TestStreamAdminCredentialRevokedMidStream(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client, hits := streamStub(t, func(conn *websocket.Conn, hits int32) {
		writeText(conn, opFrame("doc-1"))
		_ = conn.Close(4401, "credential revoked")
	})
	ch, err := client.StreamAdmin(ctx, nil, nil)
	if err != nil {
		t.Fatalf("StreamAdmin: %v", err)
	}

	ev := recvEvent(t, ch)
	if ev.Frame == nil || ev.Frame.Event == nil || ev.Frame.Event.DocID != "doc-1" {
		t.Fatalf("expected doc-1 op frame, got %+v", ev)
	}
	ev = recvEvent(t, ch)
	if ev.Err == nil {
		t.Fatalf("expected terminal error after 4401, got %+v", ev)
	}
	var rtdbErr *rtdberrors.RtDbError
	if !errors.As(ev.Err, &rtdbErr) || rtdbErr.Code != rtdberrors.CodeUnauthorized {
		t.Fatalf("expected UNAUTHORIZED terminal, got %v", ev.Err)
	}
	expectClosed(t, ch)
	if n := hits.Load(); n != 1 {
		t.Fatalf("expected no reconnect after 4401, got %d connections", n)
	}
}

// gatedStub answers hit n with reject(n) when that is a non-zero status, and
// otherwise upgrades and hands the connection to onConn.
func gatedStub(t *testing.T, reject func(hits int32) int, onConn func(conn *websocket.Conn, hits int32)) (*AdminStreamClient, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if status := reject(n); status != 0 {
			http.Error(w, "rejected", status)
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		onConn(conn, n)
	}))
	t.Cleanup(srv.Close)
	return NewAdminStreamClient(srv.URL, testStreamKey), &hits
}

func expectDoc(t *testing.T, ch <-chan AdminStreamEvent, docID string) {
	t.Helper()
	ev := recvEvent(t, ch)
	if ev.Frame == nil || ev.Frame.Event == nil || ev.Frame.Event.DocID != docID {
		t.Fatalf("expected %s op frame, got %+v", docID, ev)
	}
}

// failed redials keep retrying until one succeeds, and a 4401 on the redialed
// connection is still terminal.
func TestStreamAdminRetriesFailedRedial(t *testing.T) {
	shortBackoff(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client, hits := gatedStub(t, func(n int32) int {
		if n >= 2 && n <= 4 {
			return http.StatusServiceUnavailable
		}
		return 0
	}, func(conn *websocket.Conn, n int32) {
		if n == 1 {
			writeText(conn, opFrame("doc-1"))
			return
		}
		writeText(conn, opFrame("doc-2"))
		_ = conn.Close(4401, "credential revoked")
	})
	ch, err := client.StreamAdmin(ctx, nil, nil)
	if err != nil {
		t.Fatalf("StreamAdmin: %v", err)
	}
	expectDoc(t, ch, "doc-1")
	expectDoc(t, ch, "doc-2")
	var rtdbErr *rtdberrors.RtDbError
	if ev := recvEvent(t, ch); !errors.As(ev.Err, &rtdbErr) || rtdbErr.Code != rtdberrors.CodeUnauthorized {
		t.Fatalf("expected UNAUTHORIZED terminal, got %+v", ev)
	}
	expectClosed(t, ch)
	if n := hits.Load(); n != 5 {
		t.Fatalf("expected 5 dials, got %d", n)
	}
}

func TestStreamAdminRejectedRedialIsTerminal(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   rtdberrors.ErrorCode
	}{
		{http.StatusUnauthorized, rtdberrors.CodeUnauthorized},
		{http.StatusForbidden, rtdberrors.CodeForbidden},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			shortBackoff(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			client, hits := gatedStub(t, func(n int32) int {
				if n == 1 {
					return 0
				}
				return tc.status
			}, func(conn *websocket.Conn, _ int32) {
				writeText(conn, opFrame("doc-1"))
			})
			ch, err := client.StreamAdmin(ctx, nil, nil)
			if err != nil {
				t.Fatalf("StreamAdmin: %v", err)
			}
			expectDoc(t, ch, "doc-1")
			ev := recvEvent(t, ch)
			var rtdbErr *rtdberrors.RtDbError
			if !errors.As(ev.Err, &rtdbErr) || rtdbErr.Code != tc.code {
				t.Fatalf("expected %s terminal, got %+v", tc.code, ev)
			}
			expectClosed(t, ch)
			if n := hits.Load(); n != 2 {
				t.Fatalf("expected no retry after the rejection, got %d dials", n)
			}
		})
	}
}

func TestStreamAdminCancelWhileRedialFailing(t *testing.T) {
	shortBackoff(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	retried := make(chan struct{})
	client, _ := gatedStub(t, func(n int32) int {
		if n == 1 {
			return 0
		}
		if n == 4 {
			close(retried)
		}
		return http.StatusServiceUnavailable
	}, func(*websocket.Conn, int32) {})
	ch, err := client.StreamAdmin(ctx, nil, nil)
	if err != nil {
		t.Fatalf("StreamAdmin: %v", err)
	}
	select {
	case <-retried:
	case <-time.After(2 * time.Second):
		t.Fatal("redial was not retried")
	}
	cancel()
	expectClosed(t, ch)
}

func TestStreamAdminFrameAboveDefaultReadLimit(t *testing.T) {
	shortBackoff(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	big := strings.Repeat("d", 64<<10)
	client, hits := streamStub(t, func(conn *websocket.Conn, _ int32) {
		writeText(conn, opFrame(big))
		<-ctx.Done()
	})
	ch, err := client.StreamAdmin(ctx, nil, nil)
	if err != nil {
		t.Fatalf("StreamAdmin: %v", err)
	}
	expectDoc(t, ch, big)
	if n := hits.Load(); n != 1 {
		t.Fatalf("expected the frame on the first connection, got %d dials", n)
	}
	cancel()
	expectClosed(t, ch)
}

// waitBlockedInSend returns once a goroutine is parked in sendEvent, so a
// following cancel cannot land inside a Read (which closes the conn itself).
func waitBlockedInSend(t *testing.T) {
	t.Helper()
	buf := make([]byte, 1<<20)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, g := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
			header, _, _ := strings.Cut(g, "\n")
			if strings.Contains(header, "[select") && strings.Contains(g, "wsclient.sendEvent(") {
				return
			}
		}
		runtime.Gosched()
	}
	t.Fatal("stream goroutine never blocked in sendEvent")
}

func TestStreamAdminCancelClosesConnectionWithUnreadEvent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serverRead := make(chan error, 1)
	client, _ := streamStub(t, func(conn *websocket.Conn, _ int32) {
		writeText(conn, opFrame("doc-1"))
		readCtx, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		_, _, err := conn.Read(readCtx)
		if readCtx.Err() != nil {
			err = nil
		}
		serverRead <- err
	})
	ch, err := client.StreamAdmin(ctx, nil, nil)
	if err != nil {
		t.Fatalf("StreamAdmin: %v", err)
	}
	waitBlockedInSend(t)
	cancel()
	select {
	case err := <-serverRead:
		if err == nil {
			t.Fatal("client connection still open after cancel")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server read did not return")
	}
	expectClosed(t, ch)
}

// A server that accepts the connection and never answers the upgrade must not
// park a dial until ctx ends.
func TestStreamAdminDialIsBounded(t *testing.T) {
	old := handshakeTimeout
	handshakeTimeout = 100 * time.Millisecond
	t.Cleanup(func() { handshakeTimeout = old })
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		<-release
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := NewAdminStreamClient(srv.URL, "k").StreamAdmin(ctx, nil, nil); err == nil {
		t.Fatal("expected the dial to fail")
	}
	if ctx.Err() != nil {
		t.Fatal("dial was bounded only by the caller's ctx")
	}
}
