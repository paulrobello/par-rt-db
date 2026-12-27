// go-client/wsclient/pace.go
package wsclient

// The server closes a connection that sends more than 200 frames in any 10 s
// (server/src/ws.rs RATE_LIMIT_MAX). A session counts every frame it sends,
// replay, call and ping alike, and once a window is full the next call waits.

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/paulrobello/par-rt-db/go-client/wire"
)

const (
	// frameLimit is the most frames a session sends in one window before a call
	// has to wait, kept below the server's 200. Heartbeats count but never wait.
	frameLimit = 150
	// replayWindow is the server's 10 s window plus slack for frames that reach
	// it closer together than they were sent.
	replayWindow = 11 * time.Second
)

// session is the send state of one connection.
type session struct {
	done   chan struct{} // closed when the connection is lost
	window time.Duration
	replay bool // a redialed connection, which starts with a replay

	mu   sync.Mutex
	sent []time.Time
}

func (c *Client) newSession(replay bool) *session {
	return &session{done: make(chan struct{}), window: c.replayWindow, replay: replay}
}

func (s *session) pruneLocked(now time.Time) {
	for len(s.sent) > 0 && now.Sub(s.sent[0]) >= s.window {
		s.sent = s.sent[1:]
	}
}

// note counts a frame that is sent without waiting.
func (s *session) note() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	s.pruneLocked(now)
	s.sent = append(s.sent, now)
}

// take takes a slot and returns 0, or returns how long until one frees up.
func (s *session) take() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	s.pruneLocked(now)
	if len(s.sent) < frameLimit {
		s.sent = append(s.sent, now)
		return 0
	}
	return s.sent[len(s.sent)-frameLimit].Add(s.window).Sub(now)
}

// errNotSent fails a call that was still waiting when its connection dropped.
var errNotSent = fmt.Errorf("%w: the call was not sent", ErrConnectionLost)

// reserve waits for room in the window and takes it. The caller holds the gate.
func (s *session) reserve(ctx context.Context, closed <-chan struct{}) error {
	for {
		select {
		case <-s.done:
			return errNotSent
		default:
		}
		wait := s.take()
		if wait == 0 {
			return nil
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-closed:
			timer.Stop()
			return errClosed
		case <-s.done:
			timer.Stop()
			return errNotSent
		}
	}
}

func (c *Client) currentSession() *session {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sess
}

// sendPing writes a heartbeat past the send queue.
func (c *Client) sendPing(ctx context.Context) {
	ping, err := json.Marshal(wire.ClientPing{})
	if err != nil {
		return
	}
	if s := c.currentSession(); s != nil {
		s.note()
	}
	_ = c.writeFrame(ctx, ping)
}

// sendLater sends a release or ack frame (unsubscribe, feedUnsubscribe,
// feedAck). It goes out at once when nothing is queued and the window has room,
// and otherwise follows the queue without holding the caller. Only for frames
// whose order does not matter: their ids are never reused, and the server keeps
// the highest acked seq.
func (c *Client) sendLater(kind string, data []byte) {
	select {
	case c.gate <- struct{}{}:
		if s := c.currentSession(); s != nil && s.take() == 0 {
			defer c.gate.Unlock()
			if err := c.writeFrame(c.ctx, data); err != nil {
				slog.Debug("wsclient: frame send failed", "frame", kind, "err", err)
			}
			return
		}
		c.gate.Unlock()
	default:
	}
	go c.sendFrameBestEffort(c.ctx, kind, data)
}

// replayWrite writes one replay frame under the write lock. build runs under
// the lock and returns nil for an entry that has gone since the replay began.
// Each write is bounded on its own: the replay as a whole has no deadline.
func (c *Client) replayWrite(ctx context.Context, s *session, tr transport, build func() []byte) error {
	if err := s.reserve(ctx, c.ctx.Done()); err != nil {
		return err
	}
	if err := c.writeMu.LockCtx(ctx); err != nil {
		return err
	}
	defer c.writeMu.Unlock()
	frame := build()
	if frame == nil {
		return nil
	}
	wctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()
	return tr.Write(wctx, frame)
}

// replay re-sends every live registration on a redialed connection. It holds
// the gate taken in ensureConnected, so calls made meanwhile queue behind it.
func (c *Client) replay(ctx context.Context, s *session, tr transport) {
	defer c.gate.Unlock()
	for _, lq := range c.liveQueries() {
		if err := c.replayWrite(ctx, s, tr, lq.replayFrame); err != nil {
			_ = tr.Close()
			return
		}
	}
	if err := c.replayFeeds(ctx, s, tr); err != nil {
		_ = tr.Close()
		return
	}
	if err := c.replayPresence(ctx, s, tr); err != nil {
		_ = tr.Close()
	}
}
