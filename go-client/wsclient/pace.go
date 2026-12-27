// go-client/wsclient/pace.go
package wsclient

// The server closes a connection that sends more than 200 frames in any 10 s
// (server/src/ws.rs RATE_LIMIT_MAX), and a redial replays every subscription,
// feed and room. A session therefore paces its frames from the replay until the
// calls queued behind it have gone out.

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/paulrobello/par-rt-db/go-client/wire"
)

const (
	// replayFrameLimit is the most frames a paced session sends in one window,
	// kept below the server's 200.
	replayFrameLimit = 150
	// pingReserve is the part of that budget left to heartbeats, which never
	// wait.
	pingReserve = 5
	// replayWindow is the server's 10 s window plus slack for frames that reach
	// it closer together than they were sent.
	replayWindow = 11 * time.Second
)

// session is the send state of one connection.
type session struct {
	done   chan struct{} // closed when the connection is lost
	window time.Duration

	mu         sync.Mutex
	replaying  bool
	replayedAt time.Time // when a replay that sent something ended
	backlog    bool      // a call had to wait, and calls are still queued
	queued     int       // calls waiting to send or sending
	sent       []time.Time
}

func (c *Client) newSession(replay bool) *session {
	return &session{done: make(chan struct{}), window: c.replayWindow, replaying: replay}
}

// paced reports whether frames still count against the window.
func (s *session) paced() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pacedLocked()
}

// pacedLocked holds during the replay, for one window after it (the server
// still counts the replay's frames), and until a backlog has drained.
func (s *session) pacedLocked() bool {
	return s.replaying || s.backlog || time.Since(s.replayedAt) < s.window
}

func (s *session) enter() {
	s.mu.Lock()
	s.queued++
	s.mu.Unlock()
}

func (s *session) leave() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queued--
	if s.queued == 0 {
		s.backlog = false
	}
}

func (s *session) replayed() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.replaying = false
	if len(s.sent) > 0 {
		s.replayedAt = time.Now()
	}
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
	if s.pacedLocked() {
		now := time.Now()
		s.pruneLocked(now)
		s.sent = append(s.sent, now)
	}
}

// reserve waits for room in the window and takes it. The caller holds the gate.
func (s *session) reserve(ctx context.Context, closed <-chan struct{}) error {
	for {
		select {
		case <-s.done:
			return ErrConnectionLost
		default:
		}
		s.mu.Lock()
		if !s.pacedLocked() {
			s.sent = nil
			s.mu.Unlock()
			return nil
		}
		now := time.Now()
		s.pruneLocked(now)
		if len(s.sent) < replayFrameLimit-pingReserve {
			s.sent = append(s.sent, now)
			s.mu.Unlock()
			return nil
		}
		s.backlog = s.queued > 0
		timer := time.NewTimer(s.sent[0].Add(s.window).Sub(now))
		s.mu.Unlock()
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
			return ErrConnectionLost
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
// feedAck) without holding the caller behind a paced replay. Only for frames
// whose order does not matter: their ids are never reused, and the server keeps
// the highest acked seq.
func (c *Client) sendLater(kind string, data []byte) {
	if s := c.currentSession(); s != nil && s.paced() {
		go c.sendFrameBestEffort(c.ctx, kind, data)
		return
	}
	c.sendFrameBestEffort(c.ctx, kind, data)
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
	defer s.replayed()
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
