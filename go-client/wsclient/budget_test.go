package wsclient

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// A burst of calls on a first connection stays under the server's window, keeps
// call order, and pings keep going out while calls wait.
func TestLiveBurstIsPacedOnAFirstConnection(t *testing.T) {
	const serverWindow, calls = 400 * time.Millisecond, 320
	var limited, pingsWhileFull atomic.Int32
	order := make(chan string, calls)
	url := rvPeer(t, func(_ int32, conn *websocket.Conn) {
		rvAuthOK(conn)
		var arrivals []time.Time
		mutates := 0
		for m := r8Read(conn); m != nil; m = r8Read(conn) {
			now := time.Now()
			for len(arrivals) > 0 && now.Sub(arrivals[0]) >= serverWindow {
				arrivals = arrivals[1:]
			}
			if len(arrivals) >= 200 {
				limited.Add(1)
				return
			}
			arrivals = append(arrivals, now)
			switch m["type"] {
			case "ping":
				if mutates >= frameLimit-10 && mutates < calls {
					pingsWhileFull.Add(1)
				}
				r8Send(conn, wire.ServerPong{})
			case "subscribe":
				order <- fmt.Sprint(m["query"].(map[string]any)["table"])
				mutates++
			}
		}
	})
	c := NewClient(url, "d1", rvTok, WithHeartbeat(100*time.Millisecond))
	c.replayWindow = 500 * time.Millisecond
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		for i := range calls {
			if _, err := c.Subscribe(ctx, wire.Query{Table: strconv.Itoa(i)}); err != nil {
				return
			}
		}
	}()
	for i := range calls {
		select {
		case got := <-order:
			if got != strconv.Itoa(i) {
				t.Fatalf("frame %d was call %s", i, got)
			}
		case <-ctx.Done():
			t.Fatalf("only %d frames arrived, rate limited %d times", i, limited.Load())
		}
	}
	if limited.Load() != 0 || pingsWhileFull.Load() == 0 {
		t.Errorf("rate limited %d, pings while full %d", limited.Load(), pingsWhileFull.Load())
	}
}

// budgetClient fills a first connection's window and returns the frames after it.
func budgetClient(t *testing.T, window time.Duration) (*Client, []*Subscription, chan map[string]any, *websocket.Conn) {
	t.Helper()
	frames := make(chan map[string]any, 1024)
	conns := make(chan *websocket.Conn, 4)
	url := rvPeer(t, func(n int32, conn *websocket.Conn) {
		rvAuthOK(conn)
		if n > 1 {
			rvDrain(conn)
			return
		}
		conns <- conn
		for m := r8Read(conn); m != nil; m = r8Read(conn) {
			frames <- m
		}
	})
	c := NewClient(url, "d1", rvTok, WithBackoff(10*time.Millisecond, 10*time.Millisecond), WithHeartbeat(0))
	c.replayWindow = window
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	handles := make([]*Subscription, frameLimit)
	for i := range handles {
		h, err := c.Subscribe(context.Background(), wire.Query{Table: strconv.Itoa(i)})
		if err != nil {
			t.Fatal(err)
		}
		handles[i] = h
	}
	for range frameLimit {
		r8Next(t, frames)
	}
	return c, handles, frames, <-conns
}

func budgetWaitingMutate(t *testing.T, c *Client, ctx context.Context) chan error {
	t.Helper()
	errs := make(chan error, 1)
	go func() { _, err := c.Mutate(ctx, txnDelete("t", "a"), ""); errs <- err }()
	select {
	case err := <-errs:
		t.Fatalf("mutate did not wait: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	return errs
}

func TestCancelledWaitingCallIsNeverSent(t *testing.T) {
	c, handles, frames, _ := budgetClient(t, 500*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	errs := budgetWaitingMutate(t, c, ctx)
	cancel()
	if err := r8Next(t, errs); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	// a release frame does not hold its caller, and still arrives
	start := time.Now()
	handles[0].Close()
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Errorf("Close blocked %v on the window", d)
	}
	if m := r8Next(t, frames); m["type"] != "unsubscribe" {
		t.Fatalf("frame = %v", m)
	}
}

func TestWaitingCallWhenTheClientCloses(t *testing.T) {
	c, _, _, _ := budgetClient(t, time.Hour)
	errs := budgetWaitingMutate(t, c, context.Background())
	_ = c.Close()
	// Close also ends the connection, so either reason may win
	if err := r8Next(t, errs); !errors.Is(err, errClosed) && !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("err = %v", err)
	}
}

func TestWaitingCallWhenTheConnectionDrops(t *testing.T) {
	c, _, _, conn := budgetClient(t, time.Hour)
	errs := budgetWaitingMutate(t, c, context.Background())
	_ = conn.CloseNow()
	err := r8Next(t, errs)
	if !errors.Is(err, ErrConnectionLost) || !strings.Contains(err.Error(), "not sent") {
		t.Fatalf("err = %v", err)
	}
}

// Frames from the server are still handled while the window is full.
func TestInboundIsHandledWhileCallsWait(t *testing.T) {
	c, handles, _, conn := budgetClient(t, time.Hour)
	budgetWaitingMutate(t, c, context.Background())
	<-handles[0].Updates() // Pending
	r8Send(conn, wire.ServerQueryUpdate{QueryID: handles[0].queryID, Result: wire.String("x")})
	select {
	case snap := <-handles[0].Updates():
		if snap.Kind != SnapshotValue {
			t.Fatalf("snapshot = %v", snap)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no update while a call waits")
	}
}
