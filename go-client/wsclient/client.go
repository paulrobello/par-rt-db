// go-client/wsclient/client.go
package wsclient

// Mirrors rust-client/src/ws.rs structure: a manager goroutine owns the
// connection — auth handshake, heartbeat, exponential-backoff reconnect
// with full replay (re-auth + re-subscribe every live query), and frame
// dispatch to registered handlers. A credential rejection (UNAUTHORIZED or
// FORBIDDEN) during a reconnect handshake ends the manager for good.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// closeAuthFailed is the server's close code for a rejected credential.
const closeAuthFailed = 4401

// handshakeTimeout bounds one connection attempt (token, dial and auth) and
// the replay that follows a redial. A var so tests can shorten it.
var handshakeTimeout = 15 * time.Second

// stableUptime is how long a session must last before the next loss starts
// over at the base backoff.
const stableUptime = 5 * time.Second

// maxFrameBytes is the server's inbound frame cap (MAX_FRAME_BYTES, 64 KiB).
// It drops the socket on a larger frame, which a replay would then re-send on
// every redial, so such a frame is refused here.
const maxFrameBytes = 64 << 10

// checkFrameSize refuses an encoded frame the server would not accept.
func checkFrameSize(data []byte) error {
	if len(data) <= maxFrameBytes {
		return nil
	}
	return rtdberrors.New(rtdberrors.CodeBadRequest,
		fmt.Sprintf("frame too large: %d bytes exceeds the limit of %d", len(data), maxFrameBytes))
}

// ErrConnectionLost fails every call that was waiting for a reply when the
// connection dropped or the client was closed. The server may or may not have
// applied the request; retry a Mutate only with an idempotency key.
var ErrConnectionLost = errors.New("wsclient: connection lost")

// TokenProvider supplies the bearer token; called on every (re)connect so
// refresh-capable credentials work.
type TokenProvider func(ctx context.Context) (string, error)

// Client is the /sync websocket client.
//
// A lost connection is redialed with exponential backoff, including after an
// authErr whose code is not UNAUTHORIZED or FORBIDDEN. Those two codes (or a
// bare 4401 close) during a redial condemn the credential: reconnecting stops,
// every live subscription gets a SnapshotError and every feed ends with that
// error, and later calls that need the connection fail with the *AuthError.
// Such a client is finished; build a new one with a valid credential.
//
// Calls waiting for a reply when the connection drops fail with
// ErrConnectionLost; they are not re-sent on the new connection.
//
// The server closes a connection that sends more than 200 frames in 10 s, so
// once 150 frames went out in the last 11 s further calls wait, in call order,
// until the window frees. Heartbeats never wait. A waiting call honours its
// context, and one still waiting when the connection drops fails with an error
// matching ErrConnectionLost that says it was not sent.
//
// A call whose context ends returns the context's error at once. Its frame may
// already be on the way to the server, so retry a Mutate only with an
// idempotency key.
type Client struct {
	url       string
	db        string
	tokens    TokenProvider
	backoff   reconnectBackoff
	heartbeat time.Duration

	// ctx ends when Close runs; it bounds everything the client does on its
	// own behalf.
	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	running bool // a Connect is in progress or the manager was started
	conn    transport
	closed  bool
	authErr *AuthError // set once: the credential was rejected on redial
	writeMu ctxLock    // serializes conn.Write (coder/websocket: one writer)
	// gate queues frames in call order (blocked channel senders are served
	// first come, first served) and is held by the replay. Taken before
	// writeMu; heartbeats skip it.
	gate ctxLock
	sess *session // the send state of conn, guarded by mu
	// replayWindow is the pacing window; a field so tests can shorten it.
	replayWindow time.Duration

	// onError observes connection-loss reasons (optionally wired via
	// WithErrorHandler); never nil-checked at call sites.
	onError func(error)

	// replayed on every reconnect: active queries by query id (subs) and
	// by canonical query key (byKey, the dedupe index).
	subsMu sync.Mutex
	subs   map[string]*liveQuery
	byKey  map[string]*liveQuery
	// replies waits by correlation id; guarded by subsMu (same lock space,
	// correlation ids never collide with query ids).
	replies map[string]*pendingReply

	handlerMu sync.Mutex
	onServer  func(wire.ServerMessage) // test/observer hook

	// presence fold state: per-room last join payload (re-sent on a delta
	// seq-gap resync) and the folded member list + seq baseline that
	// presenceDelta frames apply against. Guarded by presenceMu.
	presenceMu    sync.Mutex
	presenceJoins map[string]wire.JSONValue
	presenceFolds map[string]*presenceFold
	// presenceExpiry is when a cached state set with a ttl runs out.
	presenceExpiry map[string]time.Time
	// presenceHolders lists who keeps each room joined (nameHolder or a
	// PresenceJoin's token); presenceWriter is who set its current state.
	presenceHolders map[string]map[uint64]bool
	presenceWriter  map[string]uint64
	presenceToken   uint64
	// presenceRefused marks rooms whose join may have been refused: kept, so
	// they can be left, but not replayed.
	presenceRefused map[string]bool
	// presenceConfirmed holds the rooms whose join the server has answered
	// with a snapshot on this session; presenceFailed is the app's callback.
	presenceConfirmed map[string]bool
	presenceFailed    func(room string, err *rtdberrors.RtDbError)

	// live change-feed handles by feed id; replayed on reconnect.
	feedsMu sync.Mutex
	feeds   map[string]*Feed

	wg sync.WaitGroup
}

type reconnectBackoff struct {
	base time.Duration
	max  time.Duration
}

// Option configures the client.
type Option func(*clientConfig)

type clientConfig struct {
	backoffBase time.Duration
	backoffMax  time.Duration
	heartbeat   time.Duration
	onError     func(error)
}

func (c *clientConfig) apply(opts []Option) *clientConfig {
	c.backoffBase = 500 * time.Millisecond
	c.backoffMax = 15 * time.Second
	c.heartbeat = 20 * time.Second
	for _, o := range opts {
		o(c)
	}
	return c
}

// WithBackoff overrides reconnect backoff (defaults 500ms→15s).
func WithBackoff(base, max time.Duration) Option {
	return func(c *clientConfig) { c.backoffBase, c.backoffMax = base, max }
}

// WithHeartbeat overrides the ping cadence (default 20s). Zero disables pings
// and the silent-peer check that goes with them.
func WithHeartbeat(d time.Duration) Option {
	return func(c *clientConfig) { c.heartbeat = d }
}

// WithErrorHandler installs a callback invoked with every connection-loss,
// retried connect or reconnect-failure error (observability hook; M3). A
// terminal credential rejection on a redial arrives here as an *AuthError,
// after which there are no more; one during Connect is only returned.
// The callback runs on the goroutine inside Connect until Connect succeeds and
// on the manager goroutine afterwards. Close waits for the manager, so the
// callback must not call Close.
func WithErrorHandler(fn func(error)) Option {
	return func(c *clientConfig) { c.onError = fn }
}

// NewClient builds a ws client; Connect must be called before use.
func NewClient(wsURL, db string, tokens TokenProvider, opts ...Option) *Client {
	cfg := (&clientConfig{}).apply(opts)
	ctx, cancel := context.WithCancel(context.Background())
	return &Client{
		ctx:     ctx,
		cancel:  cancel,
		writeMu: make(ctxLock, 1),
		gate:    make(ctxLock, 1),

		replayWindow: replayWindow,
		url:          wsURL,
		db:           db,
		tokens:       tokens,
		backoff:      reconnectBackoff{base: cfg.backoffBase, max: cfg.backoffMax},
		heartbeat:    cfg.heartbeat,
		onError:      cfg.onError,
		subs:         map[string]*liveQuery{},
		byKey:        map[string]*liveQuery{},
	}
}

// Connect dials, authenticates, and starts the manager goroutine. A failed
// attempt (token, dial, or an authErr that does not condemn the credential) is
// retried on the reconnect backoff until ctx is done, so bound ctx to limit
// the wait. An *AuthError with code UNAUTHORIZED or FORBIDDEN is returned
// immediately. When ctx ends first, the error wraps both ctx.Err() and the
// last attempt's error. Each attempt is bounded at 15s, and Close ends a
// Connect in progress. A Client connects once: a second Connect while one is
// running or after one succeeded is an error.
func (c *Client) Connect(ctx context.Context) error {
	if c.isClosed() {
		return errClosed
	}
	if ae := c.authFailure(); ae != nil {
		return ae
	}
	c.mu.Lock()
	if c.running {
		c.mu.Unlock()
		return errors.New("wsclient: already connected or connecting")
	}
	c.running = true
	c.mu.Unlock()
	started := false
	defer func() {
		if !started {
			c.mu.Lock()
			c.running = false
			c.mu.Unlock()
		}
	}()
	actx, stop := c.withLifecycle(ctx)
	defer stop()
	delay := c.backoff.base
	for {
		tr, err := c.dialAuthenticated(actx)
		if err == nil {
			c.mu.Lock()
			if c.closed {
				c.mu.Unlock()
				tr.Close()
				return errClosed
			}
			c.conn = tr
			c.sess = c.newSession(false)
			// under mu so Close cannot reach wg.Wait before this Add
			c.wg.Add(1)
			c.mu.Unlock()
			started = true
			// the manager outlives ctx: only Close ends it
			mctx, mstop := c.withLifecycle(context.WithoutCancel(ctx))
			go func() {
				defer mstop()
				c.manager(mctx)
			}()
			return nil
		}
		var ae *AuthError
		if errors.As(err, &ae) && ae.terminal() {
			return err
		}
		if c.isClosed() {
			return errClosed
		}
		c.onError2(err)
		if !c.sleepInterruptible(actx, delay) {
			if c.isClosed() {
				return errClosed
			}
			return fmt.Errorf("wsclient: connect: %w (last attempt: %w)", ctx.Err(), err)
		}
		delay = c.delayAfter(delay)
	}
}

var errClosed = errors.New("wsclient: client is closed")

// withLifecycle derives a context that also ends when the client closes.
func (c *Client) withLifecycle(ctx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(ctx)
	unhook := context.AfterFunc(c.ctx, cancel)
	return ctx, func() {
		unhook()
		cancel()
	}
}

// dialAuthenticated makes one connection attempt: token, dial, handshake.
func (c *Client) dialAuthenticated(ctx context.Context) (transport, error) {
	ctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()
	tok, err := c.tokens(ctx)
	if err != nil {
		return nil, fmt.Errorf("wsclient: token: %w", err)
	}
	tr, err := dial(ctx, c.url)
	if err != nil {
		return nil, fmt.Errorf("wsclient: dial: %w", err)
	}
	if err := c.authenticate(ctx, tr, tok); err != nil {
		tr.Close()
		return nil, err
	}
	return tr, nil
}

// authenticate sends auth{token, db, protocolVersion} and waits for
// authOk/authErr on the given transport (used at connect and replay).
func (c *Client) authenticate(ctx context.Context, tr transport, token string) error {
	tok := token
	frame, err := json.Marshal(wire.ClientAuth{
		Token:           &tok,
		DB:              c.db,
		ProtocolVersion: wirePtr(),
	})
	if err != nil {
		return err
	}
	if err := checkFrameSize(frame); err != nil {
		// no redial can deliver it, so it counts as a rejected credential
		return &AuthError{Envelope: wire.ErrorEnvelope{
			Code:    string(rtdberrors.CodeBadRequest),
			Message: "auth " + err.Error(),
		}, undeliverable: true}
	}
	if err := tr.Write(ctx, frame); err != nil {
		return fmt.Errorf("wsclient: auth write: %w", err)
	}
	for {
		_, data, err := tr.Read(ctx)
		if err != nil {
			if websocket.CloseStatus(err) == closeAuthFailed {
				return &AuthError{Envelope: wire.ErrorEnvelope{
					Code:    string(rtdberrors.CodeUnauthorized),
					Message: "connection closed during the auth handshake (4401)",
				}}
			}
			return fmt.Errorf("wsclient: auth read: %w", err)
		}
		msg, err := wire.UnmarshalServerMessage(data)
		if err != nil {
			return fmt.Errorf("wsclient: auth frame: %w", err)
		}
		switch m := msg.(type) {
		case wire.ServerAuthOk:
			return nil
		case wire.ServerAuthErr:
			return &AuthError{Envelope: m.Error}
		default:
			// pre-auth frames are protocol violations; keep waiting is unsafe
			return fmt.Errorf("wsclient: unexpected frame before authOk")
		}
	}
}

func wirePtr() *uint32 {
	v := uint32(wire.PROTOCOL_VERSION)
	return &v
}

// manager drives the connection lifecycle: connect (with exponential
// backoff until success or Close), read until loss, heartbeat while
// healthy, repeat. Fixes C1 (a transient reconnect failure retries until it
// succeeds) and C2 (Close during backoff wins the race). A credential
// rejection is the one failure that ends the loop.
func (c *Client) manager(ctx context.Context) {
	defer c.wg.Done()
	delay := c.backoff.base
	for {
		if c.isClosed() {
			return
		}
		tr := c.current()
		if tr == nil {
			if err := c.ensureConnected(ctx); err != nil {
				var ae *AuthError
				if errors.As(err, &ae) && ae.terminal() {
					c.failAuth(ae)
					c.onError2(err)
					return
				}
				c.onError2(err)
				if !c.sleepInterruptible(ctx, delay) {
					return
				}
				delay = c.delayAfter(delay)
				continue
			}
		}
		tr = c.current()
		if tr == nil {
			continue
		}
		sess := c.currentSession()
		if sess == nil {
			continue // Close ran
		}
		established := time.Now()
		var lastInbound atomic.Int64 // unix nanos; 0 while dispatching
		lastInbound.Store(established.UnixNano())
		hbCtx, cancelHB := context.WithCancel(ctx)
		hbDone := make(chan struct{})
		go func() {
			defer close(hbDone)
			c.heartbeatLoop(hbCtx, tr, &lastInbound)
		}()
		replayDone := make(chan struct{})
		if sess.replay {
			go func() {
				defer close(replayDone)
				c.replay(hbCtx, sess, tr)
			}()
		} else {
			close(replayDone)
		}
		err := c.readPump(ctx, tr, &lastInbound)
		cancelHB()
		close(sess.done)
		// close before anything else so a stalled writer releases the lock
		_ = tr.Close()
		<-hbDone
		<-replayDone
		// clear before failing: a call registered after failReplies must not
		// find the dead connection and wait on it
		c.clearConn()
		c.stopRetries()
		c.failReplies()
		c.onError2(err)
		if c.isClosed() || ctx.Err() != nil {
			return
		}
		// a server that accepts auth and then drops must not be redialed at
		// full speed
		if time.Since(established) >= stableUptime {
			delay = c.backoff.base
		}
		if !c.sleepInterruptible(ctx, delay) {
			return
		}
		delay = c.delayAfter(delay)
	}
}

// heartbeatLoop pings on the heartbeat cadence and drops a connection that has
// delivered nothing for two beats.
func (c *Client) heartbeatLoop(ctx context.Context, tr transport, lastInbound *atomic.Int64) {
	if c.heartbeat <= 0 {
		return
	}
	ticker := time.NewTicker(c.heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			last := lastInbound.Load()
			if last != 0 && time.Since(time.Unix(0, last)) > 2*c.heartbeat {
				_ = tr.Close()
				return
			}
			// bounded so a stalled write cannot stop the liveness check
			pctx, cancel := context.WithTimeout(ctx, c.heartbeat)
			c.sendPing(pctx)
			cancel()
		}
	}
}

// sleepInterruptible waits d or until ctx is done / the client closes.
// Returns false when the wait was abandoned.
func (c *Client) sleepInterruptible(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-c.ctx.Done():
		return false
	case <-timer.C:
		return !c.isClosed()
	}
}

func (c *Client) delayAfter(d time.Duration) time.Duration {
	d *= 2
	if d > c.backoff.max {
		return c.backoff.max
	}
	return d
}

// onError2 invokes the error hook when set.
func (c *Client) onError2(err error) {
	if err == nil {
		return
	}
	c.mu.Lock()
	fn := c.onError
	c.mu.Unlock()
	if fn != nil {
		fn(err)
	}
}

// ensureConnected dials and authenticates if no live connection exists. It
// takes the send gate before publishing the connection, so the replay the
// manager then starts goes out ahead of any new call.
func (c *Client) ensureConnected(ctx context.Context) error {
	if c.current() != nil {
		return nil
	}
	tr, err := c.dialAuthenticated(ctx)
	if err != nil {
		return err
	}
	if err := c.gate.LockCtx(ctx); err != nil {
		tr.Close()
		return err
	}
	c.mu.Lock()
	if c.closed {
		// Close already ran, so nothing else would close this connection and
		// Close would wait on its read pump
		c.mu.Unlock()
		c.gate.Unlock()
		tr.Close()
		return nil
	}
	c.conn = tr
	c.sess = c.newSession(true)
	c.mu.Unlock()
	return nil
}

// failAuth records a terminal credential rejection and ends every live
// handle with it, since no redial will ever serve them.
func (c *Client) failAuth(ae *AuthError) {
	c.mu.Lock()
	c.authErr = ae
	c.mu.Unlock()
	rerr := envelopeToRtDb(ae.Envelope)
	for _, s := range c.liveQueries() {
		s.deliver(Snapshot{Kind: SnapshotError, Err: rerr})
	}
	c.failFeeds(rerr)
}

// authFailure returns the terminal credential rejection, if any.
func (c *Client) authFailure() *AuthError {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.authErr
}

// clearConn drops the current connection reference.
func (c *Client) clearConn() {
	c.mu.Lock()
	c.conn = nil
	c.sess = nil
	c.mu.Unlock()
}

func (c *Client) readPump(ctx context.Context, tr transport, lastInbound *atomic.Int64) error {
	for {
		_, data, err := tr.Read(ctx)
		if err != nil {
			return err
		}
		lastInbound.Store(0)
		msg, err := wire.UnmarshalServerMessage(data)
		if err == nil {
			c.dispatch(ctx, msg)
		} else { // the session stays
			c.failUndecodable(data)
		}
		lastInbound.Store(time.Now().UnixNano())
	}
}

func (c *Client) dispatch(ctx context.Context, msg wire.ServerMessage) {
	// before the hook, so a callback never sees an unconfirmed room
	if m, ok := msg.(wire.ServerPresenceSnapshot); ok {
		c.confirmPresence(m.Room)
	}
	c.handlerMu.Lock()
	hook := c.onServer
	c.handlerMu.Unlock()
	if hook != nil {
		hook(msg)
	}
	c.routeReply(msg)
	c.routeFeed(msg)
	switch m := msg.(type) {
	case wire.ServerPresenceErr:
		c.presenceError(m)
	case wire.ServerQueryUpdate:
		c.subsMu.Lock()
		var targets []*liveQuery
		for _, s := range c.subs {
			if s.queryID == m.QueryID {
				targets = append(targets, s)
			}
		}
		c.subsMu.Unlock()
		for _, s := range targets {
			s.deliver(Snapshot{Kind: SnapshotValue, Value: m.Result})
		}
	case wire.ServerSubscribeErr:
		c.subsMu.Lock()
		s := c.subs[m.QueryID]
		if s != nil && transientSubscribeError(m.Error.Code) {
			c.subsMu.Unlock()
			s.retryLater(c.currentSession())
			return
		}
		c.subsMu.Unlock()
		c.endQuery(m.QueryID, envelopeToRtDb(m.Error))
	case wire.ServerPong:
		// liveness is tracked on every inbound frame by readPump.
	default:
		// mutate/schedule/presence replies surface via their own surfaces.
	}
}

// endQuery fails a live query for good.
func (c *Client) endQuery(queryID string, err *rtdberrors.RtDbError) {
	c.subsMu.Lock()
	s := c.subs[queryID]
	// the next Subscribe of this query must reach the server, not join a
	// failed one; s stays in subs so its handles close with the client
	if s != nil && c.byKey[s.key] == s {
		delete(c.byKey, s.key)
	}
	c.subsMu.Unlock()
	if s != nil {
		s.deliver(Snapshot{Kind: SnapshotError, Err: err})
	}
}

// failUndecodable fails whatever waits on a reply that strict decoding refused
// (a newer server's field). Unknown types and ids are ignored.
func (c *Client) failUndecodable(data []byte) {
	var f struct {
		Type       string `json:"type"`
		MutID      string `json:"mutId"`
		ScheduleID string `json:"scheduleId"`
		WorkflowID string `json:"workflowId"`
		QueryID    string `json:"queryId"`
		FeedID     string `json:"feedId"`
		Error      *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(data, &f) != nil {
		return
	}
	e := wire.ErrorEnvelope{
		Code:    string(rtdberrors.CodeInternal),
		Message: "the reply could not be decoded; the call may have been applied",
	}
	if f.Error != nil {
		e.Message = f.Error.Code + ": " + f.Error.Message
	}
	switch f.Type {
	case "mutateOk", "mutateErr":
		c.routeReply(wire.ServerMutateErr{MutID: f.MutID, Error: e})
	case "scheduleOk", "scheduleErr", "scheduleAck", "listSchedulesOk":
		c.routeReply(wire.ServerScheduleErr{ScheduleID: f.ScheduleID, Error: e})
	case "startWorkflowOk", "startWorkflowErr", "workflowAck", "listWorkflowsOk":
		c.routeReply(wire.ServerStartWorkflowErr{WorkflowID: f.WorkflowID, Error: e})
	case "subscribeErr":
		c.endQuery(f.QueryID, envelopeToRtDb(e))
	case "feedErr":
		c.routeFeed(wire.ServerFeedErr{FeedID: f.FeedID, Error: e})
	}
}

// transientSubscribeError reports whether a refused subscribe is worth sending
// again; a subscribe is a read, so repeating it is safe.
func transientSubscribeError(code string) bool {
	switch rtdberrors.ErrorCode(code) {
	case rtdberrors.CodeRateLimited, rtdberrors.CodeInternal, rtdberrors.CodeOverloaded:
		return true
	}
	return false
}

func (c *Client) current() transport {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn
}

func (c *Client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// Close drains the manager and closes the connection.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.cancel()
	tr := c.conn
	c.conn = nil
	c.mu.Unlock()
	if tr != nil {
		_ = tr.Close()
	}
	c.failReplies()
	c.closeSubscriptions()
	c.failFeeds(errClosed)
	c.wg.Wait()
	return nil
}

// ctxLock is a mutex whose wait can be abandoned.
type ctxLock chan struct{}

// Lock acquires the lock.
func (l ctxLock) Lock() { l <- struct{}{} }

// Unlock releases the lock.
func (l ctxLock) Unlock() { <-l }

// LockCtx acquires the lock unless ctx ends first.
func (l ctxLock) LockCtx(ctx context.Context) error {
	select {
	case l <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// sendFrame writes one client frame on the live connection. Writes are
// serialized: coder/websocket permits at most one concurrent writer, and
// user goroutines race the manager's replay here. ctx bounds only the
// caller's wait. The write itself runs on the client's context, because
// coder/websocket closes the connection when a write's context ends; a frame
// whose caller gave up may therefore still be sent.
func (c *Client) sendFrame(ctx context.Context, data []byte) error {
	if err := checkFrameSize(data); err != nil {
		return err
	}
	return c.queue(ctx, func() error { return c.writeFrame(ctx, data) })
}

// queue runs send when the frame's turn and pacing slot have come.
func (c *Client) queue(ctx context.Context, send func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s := c.currentSession()
	// Close can leave the gate held by a replay that never started
	select {
	case c.gate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-c.ctx.Done():
		return errClosed
	}
	defer c.gate.Unlock()
	if s == nil {
		// a connection may have been published while this call waited
		s = c.currentSession()
	}
	if s != nil {
		// a call made on a connection that has since dropped is not re-sent
		if err := s.reserve(ctx, c.ctx.Done()); err != nil {
			return err
		}
	}
	return send()
}

// sendDeferred is sendFrame for a frame whose content depends on state that may
// change while it waits its turn: build runs once the wait is over, and nil
// sends nothing.
func (c *Client) sendDeferred(ctx context.Context, build func() []byte) error {
	return c.queue(ctx, func() error {
		data := build()
		if data == nil {
			return nil
		}
		if err := checkFrameSize(data); err != nil {
			return err
		}
		return c.writeFrame(ctx, data)
	})
}

// writeFrame is sendFrame without the size check or the send queue.
func (c *Client) writeFrame(ctx context.Context, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := c.writeMu.LockCtx(ctx); err != nil {
		return err
	}
	tr := c.current()
	if tr == nil {
		c.writeMu.Unlock()
		if ae := c.authFailure(); ae != nil {
			return ae
		}
		return errors.New("wsclient: not connected")
	}
	done := make(chan error, 1)
	go func() {
		defer c.writeMu.Unlock()
		done <- tr.Write(c.ctx, data)
	}()
	select {
	case err := <-done:
		// a drop can fail the write before the read pump reports it
		if err != nil {
			return fmt.Errorf("%w: %w", ErrConnectionLost, err)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// sendFrameBestEffort sends a frame whose failure the caller cannot act on
// (unsubscribe, ack, heartbeat), logging the discarded error at debug level.
func (c *Client) sendFrameBestEffort(ctx context.Context, kind string, data []byte) {
	if err := c.sendFrame(ctx, data); err != nil {
		slog.Debug("wsclient: frame send failed", "frame", kind, "err", err)
	}
}

// setServerObserver installs a test/observer hook for every server frame.
func (c *Client) setServerObserver(fn func(wire.ServerMessage)) {
	c.handlerMu.Lock()
	c.onServer = fn
	c.handlerMu.Unlock()
}
