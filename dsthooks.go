package memberlist

import "time"

// dstHooks are the deterministic simulation tests' window into memberlist
// (DST.md): set through Config.dstHooks (unexported, so not part of the
// API), nil in production, where each hook costs one nil check.
type dstHooks struct {
	// changed runs after a node's entry in the node map changed, or was
	// reaped, and after its events, with the node lock held.
	changed func(m *Memberlist, name string)
	// refuted runs when the local node refutes an accusation at accused
	// with incarnation inc, with the node lock held.
	refuted func(m *Memberlist, accused, inc uint32)
	// declared runs when a suspicion of name at inc times out, just before
	// the local node declares it dead: after elapsed (on the local clock),
	// with confirmations of k needed, the timer's bounds min and max.
	declared func(m *Memberlist, name string, inc uint32, confirmations, k int, elapsed, min, max time.Duration)
	// dialed runs in sendUserMsg (SendReliable) once the connection is
	// made, before anything is written.
	dialed func(m *Memberlist)
	// notifying runs just before an event is handed to the EventDelegate.
	notifying func(m *Memberlist, t NodeEventType, n *Node)
}

func (m *Memberlist) dstChanged(name string) {
	if h := m.config.dstHooks; h != nil && h.changed != nil {
		h.changed(m, name)
	}
}

func (m *Memberlist) dstRefuted(accused, inc uint32) {
	if h := m.config.dstHooks; h != nil && h.refuted != nil {
		h.refuted(m, accused, inc)
	}
}

func (m *Memberlist) dstDeclared(name string, inc uint32, confirmations, k int, elapsed, min, max time.Duration) {
	if h := m.config.dstHooks; h != nil && h.declared != nil {
		h.declared(m, name, inc, confirmations, k, elapsed, min, max)
	}
}

func (m *Memberlist) dstDialed() {
	if h := m.config.dstHooks; h != nil && h.dialed != nil {
		h.dialed(m)
	}
}

func (m *Memberlist) dstNotifying(t NodeEventType, n *Node) {
	if h := m.config.dstHooks; h != nil && h.notifying != nil {
		h.notifying(m, t, n)
	}
}
