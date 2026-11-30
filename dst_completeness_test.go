package memberlist

// Completeness (DST.md 6, C6), in sweeps with permanent losses: a machine
// lost for good is held dead (or forgotten) by every process that was
// running when it went, within D. Each such process probes every member
// once per round of n probe intervals (scaled by its awareness, at most
// AwarenessMaxMultiplier), and a suspicion it starts ends within the
// maximum suspicion timeout; so D is two rounds at the worst awareness,
// plus the maximum suspicion timeout, plus a second of slack. Only in
// sweeps with no other faults (TestDSTLoss), where nothing else may excuse
// a late detection.

import (
	"fmt"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dstbugs"
	"github.com/prince776/go-dst-kit/dsttest"
)

// loss is one machine lost for good.
type loss struct {
	nd *node
	at time.Time // true time
}

// detectBound is D.
func (c *cluster) detectBound() time.Duration {
	conf := c.k.config(nil, "x", "10.0.0.1", 0)
	n := time.Duration(len(c.nodes))
	aw := time.Duration(max(1, conf.AwarenessMaxMultiplier))
	susp := suspicionTimeout(conf.SuspicionMult, len(c.nodes), conf.ProbeInterval) * time.Duration(max(1, conf.SuspicionMaxTimeoutMult))
	return 2*n*conf.ProbeInterval*aw + susp + time.Second
}

// checkCompleteness enables losses (at most all but two machines) and
// checks C6 for each, if strict (no other faults may excuse a late
// detection); either way C19's first half for each detected one.
func (c *cluster) checkCompleteness(h *dsttest.Harness, strict bool) {
	var losses []loss
	h.OnLoss(func(m *dsttest.Machine) bool {
		if c.spec.moving {
			return false // a machine may host no node, or another one, later
		}
		if nd := c.byName[c.nameOf(m)]; nd != nil && !nd.foreign && nd.i < c.k.joinSeeds {
			return false // a join seed: with all of them gone, no restarted node finds the cluster
		}
		left := 0
		for _, n := range c.nodes {
			if !n.m.Lost() {
				left++
			}
		}
		return left > 2
	}, func(m *dsttest.Machine) {
		nd := c.byName[c.nameOf(m)]
		losses = append(losses, loss{nd, h.World().Now()})
		c.lostAt[nd.name] = h.World().Now()
		if nd.ml != nil {
			c.lostInc[nd.name] = nd.ml.incarnation.Load()
		}
		h.Logf("memberlist: %s lost for good", nd.name)
		h.Sometimes("machine lost for good")
	})
	d := c.detectBound()
	h.Go(func(w *dst.World) {
		for i := 0; ; i++ {
			for i >= len(losses) {
				if h.Phase() == dsttest.Recovery {
					return // losses happen only in the fault phase
				}
				w.Sleep(10 * time.Millisecond)
			}
			l := losses[i]
			step := max(c.k.config(nil, "x", "10.0.0.1", 0).ProbeInterval/4, time.Millisecond)
			for {
				err := c.detected(l)
				if err == nil {
					h.Logf("memberlist: %s's loss detected by every process in %v (bound %v)", l.nd.name, w.Since(l.at), d)
					h.Sometimes("a lost machine detected by every process within D")
					break
				}
				if w.Since(l.at) > d && c.unboundedFallback() {
					h.Logf("memberlist: C6 not required: a TCP fallback dialed with no timeout (N5): %v", err)
					h.Sometimes("C6 not required: a probe loop stalled on an unbounded dial (N5)")
					break
				}
				if w.Since(l.at) > d && !strict {
					h.Sometimes("C6 not required: other faults in the seed")
					break
				}
				if w.Since(l.at) > d {
					c.failf(C6, "%v, %v after it was lost (bound %v)", err, w.Since(l.at), d)
					return
				}
				if !w.Now().Before(c.start.Add(c.runFor - 50*time.Millisecond)) {
					// The run ends inside D: undecided, counted (as C5's and
					// C11's; round 2, hunt seeds 62 and 85).
					h.Logf("memberlist: C6 undecided: its bound %v outlasts the run: %v", d, err)
					h.Sometimes("C6 undecided: D outlasts the run")
					return
				}
				w.Sleep(step)
			}
		}
	})
}

// detected checks one loss: every running process that started before it
// holds the lost node dead, left or not at all. A process is excused if
// its machine was paused since, or is slow (it stalls), or its probe loop
// waits on an unbounded dial (N5): each delays its own probes, which are
// all detection needs. Other faults only make probes of the lost node
// fail sooner.
func (c *cluster) detected(l loss) error {
	now := c.h.World().Now()
	for _, n := range c.running() {
		if !n.started.Before(l.at) {
			continue
		}
		if overlaps(n.m.Timeline().Of(dsttest.Paused).Intervals(), l.at, now) || n.m.Faulted("host.slow") || n.agent.unbounded {
			if s, ok := n.ml.nodeMap[l.nd.name]; ok && !s.DeadOrLeft() {
				c.h.Sometimes("C6 excused for a process paused, slow or stalled since the loss")
			}
			continue
		}
		if s, ok := n.ml.nodeMap[l.nd.name]; ok && !s.DeadOrLeft() {
			return fmt.Errorf("%s (boot %d) still holds %s, lost, %s at incarnation %d", n.name, n.boot, l.nd.name, s.State.metricsString(), s.Incarnation)
		}
	}
	return nil
}

// nameOf is the node of a machine.
func (c *cluster) nameOf(m *dsttest.Machine) string {
	for _, n := range c.nodes {
		if n.m == m {
			return n.name
		}
	}
	return m.Name()
}

// unboundedFallback reports whether some running process's TCP fallback
// dialed with no timeout (N5): its probe loop may be stalled on it.
func (c *cluster) unboundedFallback() bool {
	for _, n := range c.running() {
		if n.agent.unbounded {
			return true
		}
	}
	return false
}

// allDetected reports whether every running process holds name dead,
// left or not at all: C6's detection, with no process excused (C19's
// premise). Processes started after the loss count too (round 2, hunt
// seed 51): a restarted process can take the lost node alive from a
// snapshot sent before the detection and carry it on, and C19 says every
// running process.
//
// Only a dead or left at the lost process's own last incarnation or above
// counts: a lower one doesn't supersede that process's refutations, and
// memberlist rightly takes an alive at a higher incarnation still in
// flight, and passes it on (round 3's guided control, path
// 556/@102072:4986668350477282450!: everyone held it dead at 4, its last
// refutation was at 6). A process that forgot it counts by the dead it
// held before; one that never held it, as detected.
func (c *cluster) allDetected(name string, at time.Time) bool {
	inc := c.lostInc[name]
	if dstbugs.Bug("harness-c19-any-dead") {
		inc = 0 // the premise before round 3
	}
	for _, n := range c.running() {
		k := procKey{n.name, n.boot, name}
		s, ok := n.ml.nodeMap[name]
		switch {
		case ok && (!s.DeadOrLeft() || s.Incarnation < inc):
			return false
		case !ok && c.everDead(k) && c.deadInc[k] < inc:
			return false
		}
	}
	return true
}

// everDead reports whether the process has held the node dead or left.
func (c *cluster) everDead(k procKey) bool {
	_, ok := c.deadInc[k]
	return ok
}
