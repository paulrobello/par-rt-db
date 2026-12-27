package wsclient

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// A join that gives up while waiting must not forget another caller's join of
// the same room that is still waiting behind it.
func TestAbandonedJoinKeepsAnotherCallersJoin(t *testing.T) {
	c, _, frames, _ := budgetClient(t, 700*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { first <- c.JoinPresence(ctx, "lobby", wire.String("a")) }()
	time.Sleep(30 * time.Millisecond)
	go func() { second <- c.JoinPresence(context.Background(), "lobby", wire.String("b")) }()
	time.Sleep(30 * time.Millisecond)
	cancel()
	if err := r8Next(t, first); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if err := r8Next(t, second); err != nil {
		t.Fatal(err)
	}
	c.presenceMu.Lock()
	_, joined := c.presenceJoins["lobby"]
	c.presenceMu.Unlock()
	if !joined {
		t.Fatal("the second join was forgotten")
	}
	if got := r8Presence(frames, "lobby"); len(got) != 1 || got[0] != "presence" {
		t.Fatalf("frames = %v", got)
	}
}

// A claim whose join was refused releases nothing that joined afterwards.
func TestRefusedClaimDoesNotReleaseALaterJoin(t *testing.T) {
	c, _, frames, conn := budgetClient(t, 100*time.Millisecond)
	ctx := context.Background()
	refused, err := c.JoinPresenceHandle(ctx, "lobby", wire.String("a"))
	if err != nil {
		t.Fatal(err)
	}
	r8Send(conn, wire.ServerPresenceErr{Room: "lobby", Error: wire.ErrorEnvelope{Code: "FORBIDDEN", Message: "no"}})
	for marked := false; !marked; time.Sleep(time.Millisecond) {
		c.presenceMu.Lock()
		marked = c.presenceRefused["lobby"]
		c.presenceMu.Unlock()
	}
	later, err := c.JoinPresenceHandle(ctx, "lobby", wire.String("b"))
	if err != nil {
		t.Fatal(err)
	}
	if err := refused.Leave(ctx); err != nil {
		t.Fatal(err)
	}
	if got := r8Presence(frames, "lobby"); slices.Contains(got, "leavePresence") {
		t.Fatalf("frames = %v", got)
	}
	// a second claim keeps the room until it is released too
	if err := c.JoinPresence(ctx, "lobby", wire.String("c")); err != nil {
		t.Fatal(err)
	}
	if err := later.Leave(ctx); err != nil {
		t.Fatal(err)
	}
	if got := r8Presence(frames, "lobby"); slices.Contains(got, "leavePresence") {
		t.Fatalf("frames = %v", got)
	}
	if err := c.LeavePresence(ctx, "lobby"); err != nil {
		t.Fatal(err)
	}
	if got := r8Presence(frames, "lobby"); !slices.Equal(got, []string{"leavePresence"}) {
		t.Fatalf("frames = %v", got)
	}
}

// A presenceErr before the first snapshot may refuse an update, not the join:
// the membership stands and can still be left.
func TestEarlyPresenceErrKeepsTheMembership(t *testing.T) {
	c, _, frames, conn := budgetClient(t, 100*time.Millisecond)
	members := make(chan int, 4)
	c.OnPresence(func(_ string, m []wire.PresenceMember) { members <- len(m) })
	ctx := context.Background()
	join, err := c.JoinPresenceHandle(ctx, "lobby", wire.String("a"))
	if err != nil {
		t.Fatal(err)
	}
	r8Send(conn, wire.ServerPresenceErr{Room: "lobby", Error: wire.ErrorEnvelope{Code: "BAD_REQUEST", Message: "ttl"}})
	r8Send(conn, wire.ServerPresenceSnapshot{Room: "lobby", Members: []wire.PresenceMember{r8Member("1")}})
	if n := r8Next(t, members); n != 1 {
		t.Fatalf("members = %d", n)
	}
	if err := join.Leave(ctx); err != nil {
		t.Fatal(err)
	}
	if got := r8Presence(frames, "lobby"); !slices.Equal(got, []string{"presence", "leavePresence"}) {
		t.Fatalf("frames = %v", got)
	}
}
