// go-client/wsclient/presence.go
package wsclient

// Presence + WS-frame mutate/schedule/workflow surfaces (mirrors rust
// ws.rs). Replies correlate by id; presence snapshots multiplex to a
// registered room callback.

import (
	"context"
	"encoding/json"
	"fmt"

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
		return nil, ctx.Err()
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
		return "", ctx.Err()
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
	default:
		return nil, ctx.Err()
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
		return false, ctx.Err()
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
		return "", ctx.Err()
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
	default:
		return false, ctx.Err()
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
	default:
		return false, ctx.Err()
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
	default:
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("wsclient: unexpected reply to listWorkflows")
	}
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
	if c.presenceJoins == nil {
		c.presenceJoins = map[string]wire.JSONValue{}
		c.presenceFolds = map[string]*presenceFold{}
	}
	c.presenceJoins[room] = state
	c.presenceFolds[room] = &presenceFold{}
}

// replayPresence re-joins every room on a fresh connection, resetting each
// fold baseline as a join does. The write lock spans the snapshot so a
// concurrent LeavePresence cannot be overtaken by the join it undoes.
func (c *Client) replayPresence(ctx context.Context, tr transport) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.presenceMu.Lock()
	frames := make([][]byte, 0, len(c.presenceJoins))
	for room, state := range c.presenceJoins {
		c.presenceFolds[room] = &presenceFold{}
		if frame, err := json.Marshal(wire.ClientPresence{Room: room, State: state}); err == nil {
			frames = append(frames, frame)
		}
	}
	c.presenceMu.Unlock()
	for _, frame := range frames {
		_ = tr.Write(ctx, frame)
	}
}

// JoinPresence joins a room with a state blob; presenceSnapshot frames
// arrive for every member change, presenceDelta frames (protocol v3+) for
// later increments. The room is re-joined after every reconnect until
// LeavePresence; a join that returns an error is not.
func (c *Client) JoinPresence(ctx context.Context, room string, state wire.JSONValue) error {
	frame, err := json.Marshal(wire.ClientPresence{Room: room, State: state})
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.presenceMu.Lock()
	previous, rejoin := c.presenceJoins[room]
	fold := c.presenceFolds[room]
	c.presenceMu.Unlock()
	// record before sending so an immediate reply finds the fold
	c.recordJoin(room, state)
	if err := c.sendFrame(ctx, frame); err != nil {
		c.presenceMu.Lock()
		if rejoin {
			c.presenceJoins[room] = previous
		} else {
			delete(c.presenceJoins, room)
		}
		// the server never saw this join, so later deltas still apply to
		// the old member list
		if fold != nil {
			c.presenceFolds[room] = fold
		} else {
			delete(c.presenceFolds, room)
		}
		c.presenceMu.Unlock()
		// the caller gave up mid-write, so the join may still arrive
		if !rejoin && ctx.Err() != nil {
			if leave, lerr := json.Marshal(wire.ClientLeavePresence{Room: room}); lerr == nil {
				go c.sendFrameBestEffort(c.ctx, "leavePresence", leave)
			}
		}
		return err
	}
	return nil
}

// LeavePresence leaves a room and drops its join/fold state.
func (c *Client) LeavePresence(ctx context.Context, room string) error {
	c.presenceMu.Lock()
	delete(c.presenceJoins, room)
	delete(c.presenceFolds, room)
	c.presenceMu.Unlock()
	frame, err := json.Marshal(wire.ClientLeavePresence{Room: room})
	if err != nil {
		return err
	}
	return c.sendFrame(ctx, frame)
}

// UpdatePresence refreshes a joined room's state blob without re-joining: it
// sends the `presenceState` frame (the server fans a fresh snapshot out to
// every member) and updates the cached join state so a seq-gap resync re-joins
// with the latest state. The fold baseline is untouched — an update is not a
// join — and for a room never joined the frame still goes out (the server has
// no member to update and ignores it).
func (c *Client) UpdatePresence(ctx context.Context, room string, state wire.JSONValue, ttlMs *uint64) error {
	c.presenceMu.Lock()
	if _, joined := c.presenceJoins[room]; joined {
		c.presenceJoins[room] = state
	}
	c.presenceMu.Unlock()
	frame, err := json.Marshal(wire.ClientPresenceState{Room: room, State: state, TtlMs: ttlMs})
	if err != nil {
		return err
	}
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
			state := c.presenceJoins[m.Room]
			c.presenceMu.Unlock()
			if frame, err := json.Marshal(wire.ClientPresence{Room: m.Room, State: state}); err == nil {
				go c.sendFrameBestEffort(c.ctx, "presence", frame)
			}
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
