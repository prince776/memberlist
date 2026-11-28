package memberlist

// Candidate fixes for S10 (DST.md 7): events delivered after Shutdown,
// which with a ChannelEventDelegate whose reader has stopped leave a
// goroutine blocked on the node lock. Each is off unless named in
// $DSTBUG (dstbugs build); the default build delivers events exactly as
// upstream.
//
//   - fix-s10-check: skip an event once Shutdown has begun (an atomic
//     check at the delivery site). Check-then-act: a delivery that passed
//     the check still blocks. The strawman.
//   - fix-s10-lock: Shutdown sets closing under the node lock, and every
//     delivery checks it under the same lock. A delivery in progress
//     holds the lock, so Shutdown returns only after it (its reader still
//     running); none starts after.
//   - fix-s10-unlock: events are queued under the node lock and delivered
//     after it is released, in order, under a lock of their own, so a
//     blocked delegate can't hold the node lock.

// notifyEvent delivers one event, with the node lock held.
func (m *Memberlist) notifyEvent(t NodeEventType, n *Node) {
	switch {
	case bug("fix-s10-check") && m.hasShutdown():
		return
	case bug("fix-s10-lock") && m.closing:
		return
	case bug("fix-s10-unlock"):
		node := *n
		m.pendingEvents = append(m.pendingEvents, NodeEvent{Event: t, Node: &node})
		return
	}
	m.dstNotifying(t, n)
	deliverEvent(m.config.Events, t, n)
}

// flushEvents delivers the queued events (fix-s10-unlock), with the node
// lock released.
func (m *Memberlist) flushEvents() {
	if !bug("fix-s10-unlock") {
		return
	}
	m.eventLock.Lock()
	defer m.eventLock.Unlock()
	m.nodeLock.Lock()
	evs := m.pendingEvents
	m.pendingEvents = nil
	m.nodeLock.Unlock()
	for _, ev := range evs {
		m.dstNotifying(ev.Event, ev.Node)
		deliverEvent(m.config.Events, ev.Event, ev.Node)
	}
}

func deliverEvent(e EventDelegate, t NodeEventType, n *Node) {
	switch t {
	case NodeJoin:
		e.NotifyJoin(n)
	case NodeLeave:
		e.NotifyLeave(n)
	case NodeUpdate:
		e.NotifyUpdate(n)
	}
}
