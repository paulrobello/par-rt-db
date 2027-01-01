// go-client/wsclient/presence.go
package wsclient

// Presence + WS-frame mutate/schedule/workflow surfaces (mirrors rust
// ws.rs). Replies correlate by id; presence snapshots multiplex to a
// registered room callback.

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// envelopeToRtDb converts a wire error envelope into the shared error type.
func envelopeToRtDb(e wire.ErrorEnvelope) *rtdberrors.RtDbError {
	return &rtdberrors.RtDbError{
		Code:       rtdberrors.ErrorCode(e.Code),
		Message:    e.Message,
		RetryAfter: e.RetryAfter,
	}
}

// Mutate runs a transaction over WS; correlates mutateOk/mutateErr by mutId.
func (c *Client) Mutate(ctx context.Context, txn wire.Transaction, idempotencyKey string) ([]wire.StepResult, error) {
	mutID := newID()
	frameBody := wire.ClientMutate{MutID: mutID, IdempotencyKey: optStr(idempotencyKey), Txn: txn}
	frame, err := json.Marshal(frameBody)
	if err != nil {
		return nil, err
	}
	wait := c.expectReply(mutID)
	if err := c.sendFrame(ctx, frame); err != nil {
		c.dropReply(mutID)
		return nil, err
	}
	msg, err := wait.await(ctx)
	if err != nil {
		return nil, err
	}
	switch m := msg.(type) {
	case wire.ServerMutateOk:
		results := make([]wire.StepResult, len(m.Results))
		for i, raw := range m.Results {
			b, err := json.Marshal(raw)
			if err != nil {
				return nil, fmt.Errorf("wsclient: re-encode result %d: %w", i, err)
			}
			if err := json.Unmarshal(b, &results[i]); err != nil {
				return nil, fmt.Errorf("wsclient: decode result %d: %w", i, err)
			}
		}
		return results, nil
	case wire.ServerMutateErr:
		return nil, envelopeToRtDb(m.Error)
	default:
		return nil, unexpectedReply("mutate")
	}
}

// Schedule creates a job over WS; returns the minted schedule id.
func (c *Client) Schedule(ctx context.Context, when wire.ScheduleWhen, txn wire.Transaction, external bool) (string, error) {
	corrID := newID()
	body := wire.ClientSchedule{ScheduleID: corrID, When: when, Txn: txn}
	if external {
		t := true
		body.External = &t
	}
	frame, err := json.Marshal(body)
	if err != nil {
		return "", err
	}
	wait := c.expectReply(corrID)
	if err := c.sendFrame(ctx, frame); err != nil {
		c.dropReply(corrID)
		return "", err
	}
	msg, err := wait.await(ctx)
	if err != nil {
		return "", err
	}
	switch m := msg.(type) {
	case wire.ServerScheduleOk:
		return m.ID, nil
	case wire.ServerScheduleErr:
		return "", envelopeToRtDb(m.Error)
	default:
		return "", unexpectedReply("schedule")
	}
}

// ListSchedules lists jobs over WS (I4: the request side was missing).
func (c *Client) ListSchedules(ctx context.Context) ([]wire.ScheduleInfo, error) {
	corrID := newID()
	frame, err := json.Marshal(wire.ClientListSchedules{ScheduleID: corrID})
	if err != nil {
		return nil, err
	}
	wait := c.expectReply(corrID)
	if err := c.sendFrame(ctx, frame); err != nil {
		c.dropReply(corrID)
		return nil, err
	}
	msg, err := wait.await(ctx)
	if err != nil {
		return nil, err
	}
	switch m := msg.(type) {
	case wire.ServerListSchedulesOk:
		return m.Schedules, nil
	case wire.ServerScheduleErr:
		return nil, envelopeToRtDb(m.Error)
	default:
		return nil, unexpectedReply("listSchedules")
	}
}

// CancelSchedule cancels over WS; false = no-op.
func (c *Client) CancelSchedule(ctx context.Context, id string) (bool, error) {
	return c.scheduleManage(ctx, "cancelSchedule", id)
}

// PauseSchedule pauses over WS.
func (c *Client) PauseSchedule(ctx context.Context, id string) (bool, error) {
	return c.scheduleManage(ctx, "pauseSchedule", id)
}

// ResumeSchedule resumes over WS.
func (c *Client) ResumeSchedule(ctx context.Context, id string) (bool, error) {
	return c.scheduleManage(ctx, "resumeSchedule", id)
}

func (c *Client) scheduleManage(ctx context.Context, op, id string) (bool, error) {
	corrID := newID()
	var frame []byte
	var err error
	switch op {
	case "cancelSchedule":
		frame, err = json.Marshal(wire.ClientCancelSchedule{ScheduleID: corrID, ID: id})
	case "pauseSchedule":
		frame, err = json.Marshal(wire.ClientPauseSchedule{ScheduleID: corrID, ID: id})
	default:
		frame, err = json.Marshal(wire.ClientResumeSchedule{ScheduleID: corrID, ID: id})
	}
	if err != nil {
		return false, err
	}
	wait := c.expectReply(corrID)
	if err := c.sendFrame(ctx, frame); err != nil {
		c.dropReply(corrID)
		return false, err
	}
	msg, err := wait.await(ctx)
	if err != nil {
		return false, err
	}
	switch m := msg.(type) {
	case wire.ServerScheduleAck:
		if m.Error != nil {
			return false, envelopeToRtDb(*m.Error)
		}
		return m.OK, nil
	case wire.ServerScheduleErr:
		return false, envelopeToRtDb(m.Error)
	default:
		return false, unexpectedReply("schedule management")
	}
}

// StartWorkflow starts a run over WS; returns the run id from the ok's
// WorkflowInfo.
func (c *Client) StartWorkflow(ctx context.Context, spec wire.WorkflowSpec) (string, error) {
	corrID := newID()
	frame, err := json.Marshal(wire.ClientStartWorkflow{WorkflowID: corrID, Spec: spec})
	if err != nil {
		return "", err
	}
	wait := c.expectReply(corrID)
	if err := c.sendFrame(ctx, frame); err != nil {
		c.dropReply(corrID)
		return "", err
	}
	msg, err := wait.await(ctx)
	if err != nil {
		return "", err
	}
	switch m := msg.(type) {
	case wire.ServerStartWorkflowOk:
		return m.Info.ID, nil
	case wire.ServerStartWorkflowErr:
		return "", envelopeToRtDb(m.Error)
	default:
		return "", unexpectedReply("startWorkflow")
	}
}

// CancelWorkflow cancels a run over WS.
func (c *Client) CancelWorkflow(ctx context.Context, id string) (bool, error) {
	corrID := newID()
	frame, err := json.Marshal(wire.ClientCancelWorkflow{WorkflowID: corrID, ID: id})
	if err != nil {
		return false, err
	}
	wait := c.expectReply(corrID)
	if err := c.sendFrame(ctx, frame); err != nil {
		c.dropReply(corrID)
		return false, err
	}
	msg, err := wait.await(ctx)
	if err != nil {
		return false, err
	}
	switch m := msg.(type) {
	case wire.ServerWorkflowAck:
		if m.Error != nil {
			return false, envelopeToRtDb(*m.Error)
		}
		return m.OK, nil
	case wire.ServerStartWorkflowErr:
		return false, envelopeToRtDb(m.Error)
	default:
		return false, unexpectedReply("cancelWorkflow")
	}
}

// SignalWorkflow delivers a signal over WS (reply reuses WorkflowAck).
func (c *Client) SignalWorkflow(ctx context.Context, id, name string, payload wire.JSONValue) (bool, error) {
	corrID := newID()
	frame, err := json.Marshal(wire.ClientSignalWorkflow{WorkflowID: corrID, ID: id, Name: name, Payload: payload})
	if err != nil {
		return false, err
	}
	wait := c.expectReply(corrID)
	if err := c.sendFrame(ctx, frame); err != nil {
		c.dropReply(corrID)
		return false, err
	}
	msg, err := wait.await(ctx)
	if err != nil {
		return false, err
	}
	switch m := msg.(type) {
	case wire.ServerWorkflowAck:
		if m.Error != nil {
			return false, envelopeToRtDb(*m.Error)
		}
		return m.OK, nil
	case wire.ServerStartWorkflowErr:
		return false, envelopeToRtDb(m.Error)
	default:
		return false, unexpectedReply("signalWorkflow")
	}
}

// ListWorkflows lists runs over WS.
func (c *Client) ListWorkflows(ctx context.Context, status *wire.WorkflowStatus) ([]wire.WorkflowInfo, error) {
	corrID := newID()
	frame, err := json.Marshal(wire.ClientListWorkflows{WorkflowID: corrID, Status: status})
	if err != nil {
		return nil, err
	}
	wait := c.expectReply(corrID)
	if err := c.sendFrame(ctx, frame); err != nil {
		c.dropReply(corrID)
		return nil, err
	}
	msg, err := wait.await(ctx)
	if err != nil {
		return nil, err
	}
	switch m := msg.(type) {
	case wire.ServerListWorkflowsOk:
		return m.Workflows, nil
	case wire.ServerStartWorkflowErr:
		return nil, envelopeToRtDb(m.Error)
	default:
		return nil, unexpectedReply("listWorkflows")
	}
}

// unexpectedReply reports a frame of the wrong kind for a request.
func unexpectedReply(op string) error {
	return fmt.Errorf("wsclient: unexpected reply to %s", op)
}

// --- reply correlation ---

type pendingReply struct {
	ch   chan wire.ServerMessage
	drop func() // removes the entry when the caller stops waiting
}

func (c *Client) expectReply(corrID string) *pendingReply {
	p := &pendingReply{ch: make(chan wire.ServerMessage, 1), drop: func() { c.dropReply(corrID) }}
	c.subsMu.Lock()
	if c.replies == nil {
		c.replies = map[string]*pendingReply{}
	}
	c.replies[corrID] = p
	c.subsMu.Unlock()
	return p
}

// await returns the reply, ErrConnectionLost if failReplies closed the
// channel, or ctx.Err().
func (p *pendingReply) await(ctx context.Context) (wire.ServerMessage, error) {
	select {
	case m, ok := <-p.ch:
		if !ok {
			return nil, ErrConnectionLost
		}
		return m, nil
	case <-ctx.Done():
		p.drop()
		return nil, ctx.Err()
	}
}

// failReplies wakes every pending call with ErrConnectionLost and clears the
// map. routeReply only sends on an entry it removed under the same lock, so it
// never sends on a closed channel.
func (c *Client) failReplies() {
	c.subsMu.Lock()
	defer c.subsMu.Unlock()
	for _, p := range c.replies {
		close(p.ch)
	}
	clear(c.replies)
}

// cancel removes a pending reply entry; every caller invokes it on the
// failure/timeout paths so stale entries cannot leak (I5).
func (c *Client) dropReply(corrID string) {
	c.subsMu.Lock()
	delete(c.replies, corrID)
	c.subsMu.Unlock()
}

func (c *Client) routeReply(msg wire.ServerMessage) {
	var corrID string
	switch m := msg.(type) {
	case wire.ServerMutateOk:
		corrID = m.MutID
	case wire.ServerMutateErr:
		corrID = m.MutID
	case wire.ServerScheduleOk:
		corrID = m.ScheduleID
	case wire.ServerScheduleErr:
		corrID = m.ScheduleID
	case wire.ServerScheduleAck:
		corrID = m.ScheduleID
	case wire.ServerListSchedulesOk:
		corrID = m.ScheduleID
	case wire.ServerStartWorkflowOk:
		corrID = m.WorkflowID
	case wire.ServerStartWorkflowErr:
		corrID = m.WorkflowID
	case wire.ServerWorkflowAck:
		corrID = m.WorkflowID
	case wire.ServerListWorkflowsOk:
		corrID = m.WorkflowID
	default:
		return
	}
	c.subsMu.Lock()
	p := c.replies[corrID]
	delete(c.replies, corrID)
	c.subsMu.Unlock()
	if p != nil {
		select {
		case p.ch <- msg:
		default:
		}
	}
}

// --- presence ---

// presenceFold tracks one room's folded member list and delta sequence so
// presenceDelta frames (protocol v3+) apply incrementally instead of
// replacing. hasSeq is false until the first delta after a snapshot —
// snapshots carry no seq, so the snapshot→first-delta transition accepts
// whatever seq the room's counter has reached.
type presenceFold struct {
	members []wire.PresenceMember
	lastSeq uint64
	hasSeq  bool
}

// recordJoin remembers the room's last join state (re-sent on a seq-gap
// resync: re-join is idempotent on the server and resets its caught-up
// state, so the next broadcast is a full snapshot) and resets the fold
// baseline.
func (c *Client) recordJoin(room string, state wire.JSONValue) {
	c.presenceMu.Lock()
	defer c.presenceMu.Unlock()
	c.recordJoinLocked(room, state)
}

func (c *Client) recordJoinLocked(room string, state wire.JSONValue) {
	if c.presenceJoins == nil {
		c.presenceJoins = map[string]wire.JSONValue{}
		c.presenceFolds = map[string]*presenceFold{}
	}
	if c.presenceHolders == nil {
		c.presenceHolders = map[string]map[uint64]bool{}
		c.presenceWriter = map[string]uint64{}
		c.presenceRefused = map[string]bool{}
		c.presenceExpiry = map[string]time.Time{}
	}
	c.presenceJoins[room] = state
	c.presenceFolds[room] = &presenceFold{}
}

// confirmPresence records that the server accepted this session's join.
func (c *Client) confirmPresence(room string) {
	c.presenceMu.Lock()
	defer c.presenceMu.Unlock()
	if _, joined := c.presenceJoins[room]; !joined {
		return
	}
	if c.presenceConfirmed == nil {
		c.presenceConfirmed = map[string]bool{}
	}
	c.presenceConfirmed[room] = true
	delete(c.presenceRefused, room)
}

// presenceError reports a presenceErr. Before the first snapshot it may answer
// the join or an update sent behind it, so the room is only marked.
func (c *Client) presenceError(m wire.ServerPresenceErr) {
	err := envelopeToRtDb(m.Error)
	c.presenceMu.Lock()
	rooms := c.presenceErrRooms(m.Room, err)
	for _, room := range rooms {
		if _, joined := c.presenceJoins[room]; joined && !c.presenceConfirmed[room] {
			c.presenceRefused[room] = true
		}
	}
	fn := c.presenceFailed
	c.presenceMu.Unlock()
	if fn != nil {
		for _, room := range rooms {
			fn(room, err)
		}
	}
}

// presenceErrRooms returns the joined rooms a presenceErr that echoes echoed
// answers. The server cuts an oversize room name to its cap, so a join refused
// for its name is echoed under a shorter one. A frame for a room that is not
// joined, or a name refusal for one that is, answers every joined room without a
// snapshot on this session whose name is longer and starts with the echo; with
// none, it answers the room it names. Every other frame answers only that room.
// presenceMu is held.
func (c *Client) presenceErrRooms(echoed string, err *rtdberrors.RtDbError) []string {
	_, named := c.presenceJoins[echoed]
	nameRefusal := err.Code == rtdberrors.CodeBadRequest && err.Message == "invalid room name"
	if echoed != "" && (!named || nameRefusal) {
		var longer []string
		for room := range c.presenceJoins {
			if !c.presenceConfirmed[room] && len(room) > len(echoed) && strings.HasPrefix(room, echoed) {
				longer = append(longer, room)
			}
		}
		if len(longer) > 0 {
			return longer
		}
	}
	// The connection-wide callback also receives errors for rooms not joined.
	return []string{echoed}
}

// OnPresenceError registers a callback for presenceErr frames. The room stays
// registered and LeavePresence still leaves it. An error before the first member
// list may mean the join was refused: such a room is not rejoined after a
// reconnect unless a member list arrives, and joining again sends a new join
// that earlier claims share. The server cuts the room name an error echoes to
// its cap, so a join refused for an oversize name is reported on that room, by
// its start. The callback runs on the read goroutine, so it must not call Close or wait for a
// reply.
func (c *Client) OnPresenceError(fn func(room string, err *rtdberrors.RtDbError)) {
	c.presenceMu.Lock()
	c.presenceFailed = fn
	c.presenceMu.Unlock()
}

// replayPresence re-joins every room on a fresh connection, resetting each
// fold baseline as a join does. Each room is read under the write lock, so a
// concurrent LeavePresence cannot be overtaken by the join it undoes.
func (c *Client) replayPresence(ctx context.Context, s *session, tr transport) error {
	c.presenceMu.Lock()
	rooms := make([]string, 0, len(c.presenceJoins))
	for room := range c.presenceJoins {
		rooms = append(rooms, room)
	}
	clear(c.presenceConfirmed)
	c.presenceMu.Unlock()
	for _, room := range rooms {
		owed := false
		err := c.replayWrite(ctx, s, tr, func() []byte {
			c.presenceMu.Lock()
			defer c.presenceMu.Unlock()
			state, joined := c.presenceJoins[room]
			if !joined || c.presenceRefused[room] {
				return nil
			}
			c.presenceFolds[room] = &presenceFold{}
			frame, err := c.joinFrameLocked(room, state)
			if err != nil {
				return nil
			}
			_, owed = c.presenceExpiry[room]
			return frame
		})
		if err != nil {
			return err
		}
		if owed {
			if err := c.replayWrite(ctx, s, tr, c.ttlFrame(room)); err != nil {
				return err
			}
		}
	}
	return nil
}

// A join frame carries no ttl, so a cached state that has one is joined as
// null and set again: losing the second frame leaves null, not a stuck state.

// joinFrameLocked is the join of a room with the given cached state.
// presenceMu is held.
func (c *Client) joinFrameLocked(room string, state wire.JSONValue) ([]byte, error) {
	if expires, ok := c.presenceExpiry[room]; ok {
		if !time.Now().Before(expires) {
			delete(c.presenceExpiry, room)
			c.presenceJoins[room] = nil
		}
		state = nil
	}
	return json.Marshal(wire.ClientPresence{Room: room, State: state})
}

// ttlFrame builds what follows a join: the cached state with the time it has
// left, or nil when the room has no live one.
func (c *Client) ttlFrame(room string) func() []byte {
	return func() []byte {
		c.presenceMu.Lock()
		defer c.presenceMu.Unlock()
		expires, ok := c.presenceExpiry[room]
		left := time.Until(expires)
		if !ok || left <= 0 || c.presenceRefused[room] {
			return nil
		}
		ttlMs := uint64(max(left.Milliseconds(), 1))
		frame, err := json.Marshal(wire.ClientPresenceState{Room: room, State: c.presenceJoins[room], TtlMs: &ttlMs})
		if err != nil {
			return nil
		}
		return frame
	}
}

// nameHolder is the claim of every join made through JoinPresence.
const nameHolder uint64 = 0

// JoinPresence joins a room with a state blob; presenceSnapshot frames
// arrive for every member change, presenceDelta frames (protocol v3+) for
// later increments. The room is re-joined after every reconnect until
// LeavePresence; a join that returns an error is not. A nil state keeps the one
// already published.
func (c *Client) JoinPresence(ctx context.Context, room string, state wire.JSONValue) error {
	token, err := c.joinRoom(ctx, room, state)
	if err != nil {
		return err
	}
	c.presenceMu.Lock()
	defer c.presenceMu.Unlock()
	if holders := c.presenceHolders[room]; holders[token] {
		delete(holders, token)
		holders[nameHolder] = true
	}
	return nil
}

// PresenceJoin is one caller's claim on a room, from JoinPresenceHandle.
type PresenceJoin struct {
	client *Client
	room   string
	token  uint64
}

// JoinPresenceHandle is JoinPresence returning a claim that releases only this
// join. Use it where several callers share a room: LeavePresence releases it by
// name, whoever joined. Each call makes a claim of its own, also when a caller
// joins again after an OnPresenceError without releasing the earlier one.
func (c *Client) JoinPresenceHandle(ctx context.Context, room string, state wire.JSONValue) (*PresenceJoin, error) {
	token, err := c.joinRoom(ctx, room, state)
	if err != nil {
		return nil, err
	}
	return &PresenceJoin{client: c, room: room, token: token}, nil
}

// Leave releases this claim, and leaves the room when no other claim remains.
// A claim releases once: later calls, and calls after LeavePresence, do
// nothing.
func (j *PresenceJoin) Leave(ctx context.Context) error {
	c := j.client
	c.presenceMu.Lock()
	holders := c.presenceHolders[j.room]
	if !holders[j.token] {
		c.presenceMu.Unlock()
		return nil
	}
	delete(holders, j.token)
	if len(holders) > 0 {
		c.presenceMu.Unlock()
		return nil
	}
	c.forgetRoomLocked(j.room)
	c.presenceMu.Unlock()
	return c.sendLeave(ctx, j.room)
}

// joinRoom records a claim and sends the join; a failed send drops the claim.
// A nil state keeps the one already published.
func (c *Client) joinRoom(ctx context.Context, room string, state wire.JSONValue) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	c.presenceMu.Lock()
	previous, rejoin := c.presenceJoins[room]
	fold, writer := c.presenceFolds[room], c.presenceWriter[room]
	expires, expiring := c.presenceExpiry[room]
	explicit := state != nil
	if explicit {
		delete(c.presenceExpiry, room)
	} else {
		state = previous
	}
	frame, err := c.joinFrameLocked(room, state)
	if _, live := c.presenceExpiry[room]; !explicit && expiring && !live {
		state = nil // it ran out
	}
	// only a join built from a state with a ttl owes a second frame
	_, owed := c.presenceExpiry[room]
	if err != nil {
		c.presenceMu.Unlock()
		return 0, err
	}
	refused := c.presenceRefused[room]
	delete(c.presenceRefused, room)
	// record before sending so an immediate reply finds the fold
	c.recordJoinLocked(room, state)
	c.presenceToken++
	token := c.presenceToken
	if c.presenceHolders[room] == nil {
		c.presenceHolders[room] = map[uint64]bool{}
	}
	c.presenceHolders[room][token] = true
	c.presenceWriter[room] = token
	c.presenceMu.Unlock()
	err = c.sendFrame(ctx, frame)
	if err == nil {
		if owed {
			if err := c.sendDeferred(ctx, c.ttlFrame(room)); err != nil {
				slog.Debug("wsclient: frame send failed", "frame", "presenceState", "err", err)
			}
		}
		return token, nil
	}
	c.presenceMu.Lock()
	abandoned := false
	if holders := c.presenceHolders[room]; holders[token] {
		delete(holders, token)
		switch {
		case len(holders) == 0:
			c.forgetRoomLocked(room)
			abandoned = true
		case rejoin && c.presenceWriter[room] == token:
			// the server never saw this join, so later deltas still apply to
			// the old member list
			c.presenceJoins[room], c.presenceWriter[room] = previous, writer
			if expiring {
				c.presenceExpiry[room] = expires
			}
			if fold != nil {
				c.presenceFolds[room] = fold
			}
			// a snapshot may have confirmed the room while this join waited
			if refused && !c.presenceConfirmed[room] {
				c.presenceRefused[room] = true
			}
		}
	}
	c.presenceMu.Unlock()
	// the caller gave up mid-write, so the join may still arrive; a room
	// joined before may already hold a membership
	if abandoned && (ctx.Err() != nil || rejoin) {
		go c.releaseRoom(room)
	}
	return 0, err
}

// forgetRoomLocked drops a room and every claim on it. presenceMu is held.
func (c *Client) forgetRoomLocked(room string) {
	delete(c.presenceJoins, room)
	delete(c.presenceFolds, room)
	delete(c.presenceExpiry, room)
	delete(c.presenceConfirmed, room)
	delete(c.presenceHolders, room)
	delete(c.presenceWriter, room)
	delete(c.presenceRefused, room)
}

// LeavePresence leaves a room and drops its join/fold state, whoever joined it.
func (c *Client) LeavePresence(ctx context.Context, room string) error {
	c.presenceMu.Lock()
	c.forgetRoomLocked(room)
	c.presenceMu.Unlock()
	return c.sendLeave(ctx, room)
}

func (c *Client) sendLeave(ctx context.Context, room string) error {
	err := c.sendDeferred(ctx, c.leaveFrame(room))
	// the room is already forgotten, so a leave that gave up still has to go
	if err != nil && ctx.Err() != nil {
		go c.releaseRoom(room)
	}
	return err
}

// leaveFrame builds a leavePresence, or nil when the room has been joined again.
func (c *Client) leaveFrame(room string) func() []byte {
	return func() []byte {
		c.presenceMu.Lock()
		defer c.presenceMu.Unlock()
		if _, joined := c.presenceJoins[room]; joined {
			return nil
		}
		frame, err := json.Marshal(wire.ClientLeavePresence{Room: room})
		if err != nil {
			return nil
		}
		return frame
	}
}

// releaseRoom leaves a room on the client's own behalf.
func (c *Client) releaseRoom(room string) {
	if err := c.sendDeferred(c.ctx, c.leaveFrame(room)); err != nil {
		slog.Debug("wsclient: frame send failed", "frame", "leavePresence", "err", err)
	}
}

// resyncRoom re-sends a room's join with its current state, unless it was left.
func (c *Client) resyncRoom(room string) {
	owed := false
	err := c.sendDeferred(c.ctx, func() []byte {
		c.presenceMu.Lock()
		defer c.presenceMu.Unlock()
		state, joined := c.presenceJoins[room]
		if !joined {
			return nil
		}
		frame, err := c.joinFrameLocked(room, state)
		if err != nil {
			return nil
		}
		_, owed = c.presenceExpiry[room]
		return frame
	})
	if err == nil && owed {
		err = c.sendDeferred(c.ctx, c.ttlFrame(room))
	}
	if err != nil {
		slog.Debug("wsclient: frame send failed", "frame", "presence", "err", err)
	}
}

// UpdatePresence refreshes a joined room's state blob without re-joining: it
// sends the `presenceState` frame (the server fans a fresh snapshot out to
// every member) and updates the cached join state so a seq-gap resync re-joins
// with the latest state. The fold baseline is untouched — an update is not a
// join — and for a room never joined the frame still goes out (the server has
// no member to update and ignores it). A zero ttlMs is refused before anything is
// cached, as the server refuses it on every call; the cached state and its expiry
// stay as they were.
func (c *Client) UpdatePresence(ctx context.Context, room string, state wire.JSONValue, ttlMs *uint64) error {
	if ttlMs != nil && *ttlMs == 0 {
		return rtdberrors.New(rtdberrors.CodeBadRequest, "ttl must be positive")
	}
	frame, err := json.Marshal(wire.ClientPresenceState{Room: room, State: state, TtlMs: ttlMs})
	if err != nil {
		return err
	}
	// before caching: a redial re-joins with the cached state
	if err := checkFrameSize(frame); err != nil {
		return err
	}
	c.presenceMu.Lock()
	if _, joined := c.presenceJoins[room]; joined {
		c.presenceJoins[room] = state
		if ttlMs == nil {
			delete(c.presenceExpiry, room)
		} else {
			c.presenceExpiry[room] = time.Now().Add(time.Duration(min(*ttlMs, 1<<40)) * time.Millisecond)
		}
	}
	c.presenceMu.Unlock()
	return c.sendFrame(ctx, frame)
}

// OnPresence registers a callback for presence updates. The callback always
// receives the room's full member list: a presenceSnapshot replaces it, and
// a presenceDelta is folded in (joined upserted, left removed, stateChanged
// replaced, each by connection id). A delta whose seq skips ahead means a
// missed frame — applying it would poison the baseline — so the client
// drops its fold state and re-sends the room's join frame; the server
// answers with a fresh full snapshot.
func (c *Client) OnPresence(fn func(room string, members []wire.PresenceMember)) {
	c.setServerObserver(func(msg wire.ServerMessage) {
		switch m := msg.(type) {
		case wire.ServerPresenceSnapshot:
			c.presenceMu.Lock()
			fold := c.presenceFolds[m.Room]
			if fold == nil {
				fold = &presenceFold{}
				if c.presenceFolds == nil {
					c.presenceFolds = map[string]*presenceFold{}
				}
				c.presenceFolds[m.Room] = fold
			}
			fold.members = append([]wire.PresenceMember(nil), m.Members...)
			fold.lastSeq, fold.hasSeq = 0, false
			c.presenceMu.Unlock()
			fn(m.Room, m.Members)
		case wire.ServerPresenceDelta:
			room, members := c.foldPresenceDelta(m)
			if members != nil {
				fn(room, members)
			}
		}
	})
}

// foldPresenceDelta applies one presenceDelta to the room's folded list.
// Returns the room and a copy of the full folded list to deliver, or a nil
// list when the delta was dropped: unknown room (no snapshot baseline yet),
// stale duplicate (seq <= lastSeq), or a seq gap — a gap re-sends the
// room's stored join frame instead of applying.
func (c *Client) foldPresenceDelta(m wire.ServerPresenceDelta) (string, []wire.PresenceMember) {
	c.presenceMu.Lock()
	fold, ok := c.presenceFolds[m.Room]
	if !ok {
		c.presenceMu.Unlock()
		return m.Room, nil
	}
	if fold.hasSeq {
		if m.Seq <= fold.lastSeq {
			c.presenceMu.Unlock()
			return m.Room, nil
		}
		if m.Seq > fold.lastSeq+1 {
			delete(c.presenceFolds, m.Room)
			c.presenceMu.Unlock()
			go c.resyncRoom(m.Room)
			return m.Room, nil
		}
	}
	for _, j := range m.Joined {
		replaced := false
		for i := range fold.members {
			if fold.members[i].ConnectionID == j.ConnectionID {
				fold.members[i] = j
				replaced = true
				break
			}
		}
		if !replaced {
			fold.members = append(fold.members, j)
		}
	}
	if len(m.Left) > 0 {
		kept := fold.members[:0]
		for _, mem := range fold.members {
			dropped := false
			for _, id := range m.Left {
				if mem.ConnectionID == id {
					dropped = true
					break
				}
			}
			if !dropped {
				kept = append(kept, mem)
			}
		}
		fold.members = kept
	}
	for _, s := range m.StateChanged {
		for i := range fold.members {
			if fold.members[i].ConnectionID == s.ConnectionID {
				fold.members[i] = s
				break
			}
		}
	}
	fold.lastSeq, fold.hasSeq = m.Seq, true
	members := make([]wire.PresenceMember, len(fold.members))
	copy(members, fold.members)
	c.presenceMu.Unlock()
	return m.Room, members
}

// optStr returns nil for empty strings (omitted fields).
func optStr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
