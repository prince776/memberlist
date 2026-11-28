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

import (
	"errors"
	"fmt"

	"github.com/prince776/go-dst-kit/dstbugs"
)

// notifyEvent delivers one event, with the node lock held.
func (m *Memberlist) notifyEvent(t NodeEventType, n *Node) {
	switch {
	case dstbugs.Fix("fix-s10-check") && m.hasShutdown():
		return
	case dstbugs.Fix("fix-s10-lock") && m.closing:
		return
	case dstbugs.Fix("fix-s10-unlock"):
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
	if !dstbugs.Fix("fix-s10-unlock") {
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

// errLeft is Join's error after Leave, with the candidate fix for #217 and
// #140 (fix-join-after-leave; DST.md 17, A5): Leave is final for the
// instance, so a rejoin needs a new one (as Serf does).
var errShutdown = errors.New("memberlist: this node has shut down")

var errLeft = errors.New("memberlist: this node has left; create a new Memberlist to join again")

// selfIncAbove reports whether the local node's incarnation is above inc
// (S2's candidate fix, fix-retry-self-inc).
func (m *Memberlist) selfIncAbove(inc uint32) bool {
	m.nodeLock.RLock()
	defer m.nodeLock.RUnlock()
	s, ok := m.nodeMap[m.config.Name]
	return ok && s.Incarnation > inc
}

// aliveFitsPacket reports an error if a's alive message can't fit one
// gossip packet (N6's candidate fix, fix-meta-fits-packet): the budget is
// gossip's own, UDPBufferSize less the compound, label and encryption
// overheads.
func (m *Memberlist) aliveFitsPacket(a *alive) error {
	buf, err := encode(aliveMsg, a, m.config.MsgpackUseNewTimeFormat)
	if err != nil {
		return err
	}
	avail := m.config.UDPBufferSize - compoundHeaderOverhead - labelOverhead(m.config.Label)
	if m.config.EncryptionEnabled() {
		avail -= encryptOverhead(m.encryptionVersion())
	}
	if buf.Len()+compoundOverhead > avail {
		return fmt.Errorf("memberlist: node meta of %d bytes makes an alive message of %d bytes, over the %d a gossip packet holds (UDPBufferSize %d)", len(a.Meta), buf.Len(), avail-compoundOverhead, m.config.UDPBufferSize)
	}
	return nil
}
