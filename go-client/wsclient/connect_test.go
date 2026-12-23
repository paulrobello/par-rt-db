// go-client/wsclient/connect_test.go
package wsclient

// Connect's retry contract, and the failure of calls that are waiting for a
// reply when the connection goes away.

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

func TestConnectRetriesTransientAuthErr(t *testing.T) {
	fp := newFakePeer(t)
	fp.rejects <- string(rtdberrors.CodeRateLimited)
	var dials atomic.Int32
	c := NewClient(wsURL(fp), "d1", func(context.Context) (string, error) {
		dials.Add(1)
		return "tk", nil
	}, WithBackoff(10*time.Millisecond, 20*time.Millisecond))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if got := dials.Load(); got != 2 {
		t.Fatalf("dials = %d, want 2", got)
	}
}

func TestConnectReturnsTerminalAuthErrWithoutRedial(t *testing.T) {
	for _, reply := range []string{
		string(rtdberrors.CodeUnauthorized),
		string(rtdberrors.CodeForbidden),
		bareAuthClose,
	} {
		t.Run(reply, func(t *testing.T) {
			fp := newFakePeer(t)
			fp.rejects <- reply
			var dials atomic.Int32
			// a retry would sit in this backoff until ctx expired
			c := NewClient(wsURL(fp), "d1", func(context.Context) (string, error) {
				dials.Add(1)
				return "tk", nil
			}, WithBackoff(time.Minute, time.Minute))
			defer c.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			err := c.Connect(ctx)
			var ae *AuthError
			if !errors.As(err, &ae) || !ae.terminal() {
				t.Fatalf("connect: %v", err)
			}
			if errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("connect retried a terminal rejection: %v", err)
			}
			if got := dials.Load(); got != 1 {
				t.Fatalf("dials = %d, want 1", got)
			}
		})
	}
}

func TestConnectStopsWhenContextEnds(t *testing.T) {
	fp := newFakePeer(t)
	fp.rejects <- string(rtdberrors.CodeRateLimited)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// cancelled from the error hook, so ctx ends during the first backoff
	c := NewClient(wsURL(fp), "d1", func(context.Context) (string, error) { return "tk", nil },
		WithBackoff(time.Minute, time.Minute),
		WithErrorHandler(func(error) { cancel() }))
	defer c.Close()
	err := c.Connect(ctx)
	var ae *AuthError
	if !errors.Is(err, context.Canceled) || !errors.As(err, &ae) {
		t.Fatalf("connect: %v", err)
	}
}

func TestPendingCallsFailWhenConnectionDrops(t *testing.T) {
	cases := []struct {
		frame string
		call  func(context.Context, *Client) error
	}{
		{"mutate", func(ctx context.Context, c *Client) error {
			_, err := c.Mutate(ctx, txnDelete("items", "a"), "")
			return err
		}},
		{"schedule", func(ctx context.Context, c *Client) error {
			_, err := c.Schedule(ctx, wire.WhenAfterMs{Ms: 1}, txnDelete("items", "a"), false)
			return err
		}},
		{"listSchedules", func(ctx context.Context, c *Client) error {
			_, err := c.ListSchedules(ctx)
			return err
		}},
		{"cancelSchedule", func(ctx context.Context, c *Client) error {
			_, err := c.CancelSchedule(ctx, "job1")
			return err
		}},
		{"startWorkflow", func(ctx context.Context, c *Client) error {
			_, err := c.StartWorkflow(ctx, wire.WorkflowSpec{Name: "etl", Steps: []wire.WorkflowStepSpec{{
				Txn: &wire.Transaction{Steps: []wire.Step{wire.StepDelete{Table: "items", ID: "a"}}},
			}}})
			return err
		}},
		{"cancelWorkflow", func(ctx context.Context, c *Client) error {
			_, err := c.CancelWorkflow(ctx, "run1")
			return err
		}},
		{"signalWorkflow", func(ctx context.Context, c *Client) error {
			_, err := c.SignalWorkflow(ctx, "run1", "go", wire.Object{})
			return err
		}},
		{"listWorkflows", func(ctx context.Context, c *Client) error {
			_, err := c.ListWorkflows(ctx, nil)
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.frame, func(t *testing.T) {
			fp := newFakePeer(t)
			c, peer := newConnectedClient(t, fp)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			errCh := make(chan error, 1)
			go func() { errCh <- tc.call(ctx, c) }()
			_ = fp.nextFrame(t, tc.frame) // the call is now in flight
			_ = peer.CloseNow()
			assertConnectionLost(t, c, errCh)
		})
	}
}

func TestPendingCallFailsOnClientClose(t *testing.T) {
	fp := newFakePeer(t)
	c, _ := newConnectedClient(t, fp)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		_, err := c.Mutate(ctx, txnDelete("items", "a"), "")
		errCh <- err
	}()
	_ = fp.nextFrame(t, "mutate")
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	assertConnectionLost(t, c, errCh)
}

func assertConnectionLost(t *testing.T, c *Client, errCh <-chan error) {
	t.Helper()
	select {
	case err := <-errCh:
		if !errors.Is(err, ErrConnectionLost) {
			t.Fatalf("pending call error = %v, want ErrConnectionLost", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pending call did not fail")
	}
	c.subsMu.Lock()
	leaked := len(c.replies)
	c.subsMu.Unlock()
	if leaked != 0 {
		t.Fatalf("pending replies left: %d", leaked)
	}
}
