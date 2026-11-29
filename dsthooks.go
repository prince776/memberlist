package memberlist

import (
	"net"
	"strings"
	"time"

	"github.com/prince776/go-dst-kit/dstbugs"
)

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
	// fallback runs when a probe's TCP fallback ping of target starts,
	// with the deadline it was given (both on the local clock).
	fallback func(m *Memberlist, target string, deadline time.Time)
	// selfRace runs in UpdateNode ("update") and Leave ("leave") between
	// taking the local node's incarnation and applying it, without the
	// node lock: where a refutation can come in between (S2, S3).
	selfRace func(m *Memberlist, op string)
	// pushPull runs as an incoming push-pull's handler starts (delta 1)
	// and returns (-1), and when it refuses one as too many (refused).
	pushPull func(m *Memberlist, delta int, refused bool)
	// fallbackWanted runs when a probe of target decides on a TCP
	// fallback (TCP pings on, the target at protocol 3 or more), and
	// fallbackDone when that probe has failed everything and is about to
	// count it a failure, the fallback's goroutine done.
	fallbackWanted func(m *Memberlist, target string)
	fallbackDone   func(m *Memberlist, target string)
	// pushedAfterShutdown runs when an instance that has shut down starts
	// a push-pull (N7: a Join still in flight, or a periodic push-pull
	// whose tick came just before). One already under way is not counted.
	pushedAfterShutdown func(m *Memberlist)
	// merged runs after a push-pull's merge completed, on either side,
	// with the peer's address (host:port; the handler side's is the
	// connection's remote end).
	merged func(m *Memberlist, peer string)
}

func (m *Memberlist) dstMerged(peer string) {
	if h := m.config.dstHooks; h != nil && h.merged != nil {
		h.merged(m, peer)
	}
}

func (m *Memberlist) dstMergedConn(conn net.Conn) {
	if h := m.config.dstHooks; h != nil && h.merged != nil {
		h.merged(m, conn.RemoteAddr().String())
	}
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

func (m *Memberlist) dstFallback(target string, deadline time.Time) {
	if h := m.config.dstHooks; h != nil && h.fallback != nil {
		h.fallback(m, target, deadline)
	}
}

func (m *Memberlist) dstSelfRace(op string) {
	if h := m.config.dstHooks; h != nil && h.selfRace != nil {
		h.selfRace(m, op)
	}
}

func (m *Memberlist) dstPushPull(delta int, refused bool) {
	if h := m.config.dstHooks; h != nil && h.pushPull != nil {
		h.pushPull(m, delta, refused)
	}
}

func (m *Memberlist) dstFallbackWanted(target string) {
	if h := m.config.dstHooks; h != nil && h.fallbackWanted != nil {
		h.fallbackWanted(m, target)
	}
}

func (m *Memberlist) dstPushedAfterShutdown() {
	if h := m.config.dstHooks; h != nil && h.pushedAfterShutdown != nil {
		h.pushedAfterShutdown(m)
	}
}

func (m *Memberlist) dstFallbackDone(target string) {
	if h := m.config.dstHooks; h != nil && h.fallbackDone != nil {
		h.fallbackDone(m, target)
	}
}

// fixed reports whether the candidate fix name ("fix-...") is on and not
// overridden by its "upstream-..." switch, which keeps upstream's
// behaviour while the checks stay as strict as with the fix: a check that
// only the fix satisfies is shown to fail on upstream that way
// (dst_bugs_test.go).
func fixed(name string) bool {
	return dstbugs.Fix(name) && !dstbugs.Bug("upstream-"+strings.TrimPrefix(name, "fix-"))
}
