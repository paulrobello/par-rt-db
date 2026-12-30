// go-client/wsclient/subscription.go
package wsclient

// Mirrors rust ws.rs subscription semantics: channel-based snapshots
// (Pending → Value/Error), dedupe by canonical query shape, refcounted
// Close that sends unsubscribe on the last handle.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	mrand "math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// SnapshotKind mirrors rust's Pending | Value | Error.
type SnapshotKind uint8

// Snapshot kinds.
const (
	SnapshotPending SnapshotKind = iota
	SnapshotValue
	SnapshotError
)

// Snapshot is one subscription update.
type Snapshot struct {
	Kind  SnapshotKind
	Value wire.JSONValue
	Err   *rtdberrors.RtDbError
}

// AuthError reports a rejected auth handshake. UNAUTHORIZED or FORBIDDEN
// condemns the credential: Connect returns it, and on a redial the client
// stops reconnecting. Any other code is transient and another attempt follows,
// both in Connect and on a redial. A token whose auth frame exceeds the
// server's 64 KiB cap is refused locally with BAD_REQUEST and is terminal too.
type AuthError struct {
	Envelope wire.ErrorEnvelope
	// undeliverable marks a token too large to send at all.
	undeliverable bool
}

// Error implements error.
func (e *AuthError) Error() string {
	return fmt.Sprintf("wsclient: auth rejected: %s: %s", e.Envelope.Code, e.Envelope.Message)
}

// terminal reports whether the rejection condemns the credential (the
// server's 4401 close set).
func (e *AuthError) terminal() bool {
	if e.undeliverable {
		return true
	}
	switch rtdberrors.ErrorCode(e.Envelope.Code) {
	case rtdberrors.CodeUnauthorized, rtdberrors.CodeForbidden:
		return true
	}
	return false
}

// Subscription is one handle on a live query.
type Subscription struct {
	*liveQuery
	closed  bool // guarded by mu
	updates chan Snapshot
}

// liveQuery is the server-side subscription shared by identical queries.
type liveQuery struct {
	queryID string
	key     string // canonical query key for dedupe
	client  *Client
	q       wire.Query

	// mu is taken after client.subsMu when both are held.
	mu      sync.Mutex
	refs    int
	last    Snapshot // seeds a handle that joins late
	handles map[*Subscription]struct{}
	// retry re-sends a refused subscribe; retries counts refusals in a row
	retry   *time.Timer
	retries int
}

// updatesChanCap bounds the snapshot buffer.
const updatesChanCap = 64

// Subscribe registers a live query. Identical queries (canonical JSON
// equality) share ONE server-side subscription, but each call returns its own
// handle and channel, starting with the query's current snapshot (Pending
// until the server answers). The channel closes on Subscription.Close or
// Client.Close. An error means nothing stays registered.
func (c *Client) Subscribe(ctx context.Context, q wire.Query) (*Subscription, error) {
	key, err := canonicalKey(q)
	if err != nil {
		return nil, err
	}
	id := newID()
	frame, err := json.Marshal(wire.ClientSubscribe{QueryID: id, Query: q})
	if err != nil {
		return nil, err
	}
	// before registration: a redial would replay a query the server refuses
	if err := checkFrameSize(frame); err != nil {
		return nil, err
	}
	// One critical section across the dedupe check AND registration: two
	// concurrent identical Subscribes must not both miss the check and
	// double-register.
	c.subsMu.Lock()
	// Checked under subsMu so a handle is either refused here or seen by
	// failAuth and Close; it can never be registered and left waiting.
	if ae := c.authFailure(); ae != nil {
		c.subsMu.Unlock()
		return nil, ae
	}
	if c.isClosed() {
		c.subsMu.Unlock()
		return nil, errClosed
	}
	if existing := c.byKey[key]; existing != nil {
		h := existing.newHandle()
		c.subsMu.Unlock()
		return h, nil
	}
	lq := &liveQuery{
		queryID: id,
		key:     key,
		client:  c,
		q:       q,
		last:    Snapshot{Kind: SnapshotPending},
		handles: map[*Subscription]struct{}{},
	}
	sub := lq.newHandle()
	// register before sending so an immediate queryUpdate is not dropped (M5)
	c.subs[id] = lq
	c.byKey[key] = lq
	c.subsMu.Unlock()
	if err := c.sendFrame(ctx, frame); err != nil {
		if sub.release() {
			// the caller gave up mid-write, so the frame may still arrive
			if ctx.Err() != nil {
				go lq.unsubscribe()
			}
		} else {
			// handles that joined meanwhile still need the server side
			go c.sendFrameBestEffort(c.ctx, "subscribe", frame)
		}
		return nil, err
	}
	return sub, nil
}

func (lq *liveQuery) newHandle() *Subscription {
	lq.mu.Lock()
	defer lq.mu.Unlock()
	h := &Subscription{liveQuery: lq, updates: make(chan Snapshot, updatesChanCap)}
	h.updates <- lq.last
	lq.handles[h] = struct{}{}
	lq.refs++
	return h
}

// Updates yields snapshots until the subscription closes.
func (s *Subscription) Updates() <-chan Snapshot {
	return s.updates
}

// Close drops this handle; the last one unsubscribes server-side.
func (s *Subscription) Close() {
	if s.release() {
		s.unsubscribe()
	}
}

// release closes this handle and reports whether it was the query's last one,
// in which case the query is already unregistered.
func (s *Subscription) release() bool {
	c := s.client
	c.subsMu.Lock()
	defer c.subsMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.closed = true
	close(s.updates)
	delete(s.handles, s)
	s.refs--
	if s.refs > 0 {
		return false
	}
	s.stopRetryLocked()
	delete(c.subs, s.queryID)
	if c.byKey[s.key] == s.liveQuery {
		delete(c.byKey, s.key)
	}
	return true
}

func (lq *liveQuery) unsubscribe() {
	if frame, err := json.Marshal(wire.ClientUnsubscribe{QueryID: lq.queryID}); err == nil {
		lq.client.sendLater("unsubscribe", frame)
	}
}

func (c *Client) liveQueries() []*liveQuery {
	c.subsMu.Lock()
	defer c.subsMu.Unlock()
	live := make([]*liveQuery, 0, len(c.subs))
	for _, lq := range c.subs {
		live = append(live, lq)
	}
	return live
}

// closeSubscriptions closes every handle's channel (client shutdown).
func (c *Client) closeSubscriptions() {
	c.subsMu.Lock()
	defer c.subsMu.Unlock()
	for _, lq := range c.subs {
		lq.mu.Lock()
		for h := range lq.handles {
			h.closed = true
			close(h.updates)
		}
		clear(lq.handles)
		lq.refs = 0
		lq.stopRetryLocked()
		lq.mu.Unlock()
	}
	clear(c.subs)
	clear(c.byKey)
}

// deliver pushes a snapshot to every handle without blocking the read pump.
// Sends happen under mu, the lock a handle is closed under, so a send can
// never race a close (C3).
func (lq *liveQuery) deliver(snap Snapshot) {
	lq.mu.Lock()
	defer lq.mu.Unlock()
	lq.last = snap
	if snap.Kind == SnapshotValue {
		lq.retries = 0
	}
	for h := range lq.handles {
		h.push(snap)
	}
}

func (s *Subscription) push(snap Snapshot) {
	select {
	case s.updates <- snap:
	default:
		// buffer full: drop the oldest and enqueue
		select {
		case <-s.updates:
		default:
		}
		select {
		case s.updates <- snap:
		default:
		}
	}
}

// replayFrame is the subscribe frame for a redialed connection, or nil when the
// last handle has closed (and unsubscribed) since the replay began.
func (lq *liveQuery) replayFrame() []byte {
	lq.mu.Lock()
	defer lq.mu.Unlock()
	if lq.refs == 0 {
		return nil
	}
	frame, err := json.Marshal(wire.ClientSubscribe{QueryID: lq.queryID, Query: lq.q})
	if err != nil {
		return nil
	}
	return frame
}

// retryLater re-sends the subscribe on the session that refused it, after the
// reconnect backoff with jitter.
func (lq *liveQuery) retryLater(s *session) {
	c := lq.client
	lq.mu.Lock()
	defer lq.mu.Unlock()
	if lq.refs == 0 {
		return
	}
	lq.stopRetryLocked()
	delay := c.backoff.base
	for i := 0; i < lq.retries && delay < c.backoff.max; i++ {
		delay = c.delayAfter(delay)
	}
	lq.retries++
	if delay > 1 {
		delay = delay/2 + mrand.N(delay/2)
	}
	lq.retry = time.AfterFunc(delay, func() {
		err := c.sendDeferred(c.ctx, func() []byte {
			// a new session replays every query itself
			if c.currentSession() != s {
				return nil
			}
			return lq.replayFrame()
		})
		if err != nil {
			slog.Debug("wsclient: subscribe retry failed", "err", err)
		}
	})
}

func (lq *liveQuery) stopRetryLocked() {
	if lq.retry != nil {
		lq.retry.Stop()
		lq.retry = nil
	}
}

// stopRetries drops every pending retry.
func (c *Client) stopRetries() {
	for _, lq := range c.liveQueries() {
		lq.mu.Lock()
		lq.stopRetryLocked()
		lq.mu.Unlock()
	}
}

// canonicalKey marshals the query — encoding/json sorts map keys, so the
// marshal output IS the canonical form for dedupe.
func canonicalKey(q wire.Query) (string, error) {
	b, err := json.Marshal(q)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// newID mints a 128-bit hex id; if the crypto RNG fails (cannot on normal
// platforms), a time-and-counter fallback keeps ids unique within a run.
func newID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err == nil {
		return hex.EncodeToString(b)
	}
	return fmt.Sprintf("fallback-%d-%d", time.Now().UnixNano(), idFallback.Add(1))
}

var idFallback atomic.Uint64
