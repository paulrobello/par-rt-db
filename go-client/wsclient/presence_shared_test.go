package wsclient

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/paulrobello/par-rt-db/go-client/wire"
)

func sharedRefuse(t *testing.T, c *Client, conn *websocket.Conn) {
	t.Helper()
	r8Send(conn, wire.ServerPresenceErr{Room: "lobby", Error: wire.ErrorEnvelope{Code: "BAD_REQUEST", Message: "ttl"}})
	for marked := false; !marked; time.Sleep(time.Millisecond) {
		c.presenceMu.Lock()
		marked = c.presenceRefused["lobby"]
		c.presenceMu.Unlock()
	}
}

// sharedState is the state of the next join frame for the room.
func sharedState(t *testing.T, frames chan map[string]any) any {
	t.Helper()
	for {
		if m := r8Next(t, frames); m["room"] == "lobby" && m["type"] == "presence" {
			return m["state"]
		}
	}
}

// A join of a marked room shares it with the claims made before the refusal.
func TestRejoinOfAMarkedRoomKeepsEarlierClaims(t *testing.T) {
	for _, earlierFirst := range []bool{true, false} {
		t.Run("earlierFirst="+strconv.FormatBool(earlierFirst), func(t *testing.T) {
			c, _, frames, conn := budgetClient(t, 100*time.Millisecond)
			members := make(chan int, 4)
			c.OnPresence(func(_ string, m []wire.PresenceMember) { members <- len(m) })
			ctx := context.Background()
			earlier, err := c.JoinPresenceHandle(ctx, "lobby", wire.String("a"))
			if err != nil {
				t.Fatal(err)
			}
			sharedRefuse(t, c, conn)
			later, err := c.JoinPresenceHandle(ctx, "lobby", wire.String("b"))
			if err != nil {
				t.Fatal(err)
			}
			r8Send(conn, wire.ServerPresenceSnapshot{Room: "lobby", Members: []wire.PresenceMember{r8Member("1")}})
			if n := r8Next(t, members); n != 1 {
				t.Fatalf("members = %d", n)
			}
			first, last := later, earlier
			if earlierFirst {
				first, last = earlier, later
			}
			for range 2 { // a claim releases once
				if err := first.Leave(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if got := r8Presence(frames, "lobby"); !slices.Equal(got, []string{"presence", "presence"}) {
				t.Fatalf("frames = %v", got)
			}
			for range 2 {
				if err := last.Leave(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if got := r8Presence(frames, "lobby"); !slices.Equal(got, []string{"leavePresence"}) {
				t.Fatalf("frames = %v", got)
			}
		})
	}
}

func TestJoinWithoutStateKeepsThePublishedState(t *testing.T) {
	c, _, frames, conn := budgetClient(t, 100*time.Millisecond)
	ctx := context.Background()
	if err := c.JoinPresence(ctx, "lobby", wire.String("a")); err != nil {
		t.Fatal(err)
	}
	if got := sharedState(t, frames); got != "a" {
		t.Fatalf("state = %v", got)
	}
	sharedRefuse(t, c, conn)
	for _, join := range []struct {
		state wire.JSONValue
		want  any
	}{{nil, "a"}, {wire.String("b"), "b"}, {wire.Null{}, nil}} {
		if _, err := c.JoinPresenceHandle(ctx, "lobby", join.state); err != nil {
			t.Fatal(err)
		}
		if got := sharedState(t, frames); got != join.want {
			t.Fatalf("state = %v, want %v", got, join.want)
		}
	}
}

// A rejoin that gives up unsent leaves the room marked for the earlier claim.
func TestAbandonedRejoinKeepsTheMarkAndTheEarlierClaim(t *testing.T) {
	c, _, frames, conn := budgetClient(t, 700*time.Millisecond)
	earlier, err := c.JoinPresenceHandle(context.Background(), "lobby", wire.String("a"))
	if err != nil {
		t.Fatal(err)
	}
	// fill the window that opened for that join
	for i := range frameLimit - 1 {
		if _, err := c.Subscribe(context.Background(), wire.Query{Table: "more" + strconv.Itoa(i)}); err != nil {
			t.Fatal(err)
		}
	}
	sharedRefuse(t, c, conn)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := c.JoinPresenceHandle(ctx, "lobby", wire.String("b")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	c.presenceMu.Lock()
	refused, state := c.presenceRefused["lobby"], c.presenceJoins["lobby"]
	c.presenceMu.Unlock()
	if !refused || state != wire.JSONValue(wire.String("a")) {
		t.Fatalf("refused = %v, state = %v", refused, state)
	}
	if err := earlier.Leave(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := r8Presence(frames, "lobby"); !slices.Equal(got, []string{"presence", "leavePresence"}) {
		t.Fatalf("frames = %v", got)
	}
}
