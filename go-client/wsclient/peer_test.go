package wsclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/coder/websocket"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

func rvTok(context.Context) (string, error) { return "tk", nil }

// rvPeer runs h for each accepted connection (n starts at 1).
func rvPeer(t *testing.T, h func(n int32, conn *websocket.Conn)) string {
	t.Helper()
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		h(n.Add(1), conn)
	}))
	t.Cleanup(func() { srv.CloseClientConnections(); go srv.Close() })
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

func rvAuthOK(conn *websocket.Conn) {
	_, _, _ = conn.Read(context.Background())
	ok, _ := json.Marshal(wire.ServerAuthOk{User: wire.AuthedUser{Kind: wire.UserKindMachine}})
	_ = conn.Write(context.Background(), websocket.MessageText, ok)
}

func rvDrain(conn *websocket.Conn) {
	for {
		if _, _, err := conn.Read(context.Background()); err != nil {
			return
		}
	}
}
