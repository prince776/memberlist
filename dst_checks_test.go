package memberlist

// The checks (DST.md 6). White-box ones read each running process's node
// map directly: Always invariants run between scheduling steps, when no
// goroutine holds a lock.

import (
	"bytes"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dstbugs"
	"github.com/prince776/go-dst-kit/dsttest"
)

// converged is C5: every running node sees exactly the running nodes, all
// alive, with the incarnation each holds for itself (with foreign nodes
// split off, the running nodes of its own cluster).
func (c *cluster) converged() error {
	for _, n := range c.nodes {
		if !n.m.Dead() && !n.shut && n.ml == nil {
			return fmt.Errorf("%s is booting", n.name)
		}
	}
	for _, g := range c.groups() {
		if err := c.convergedGroup(g); err != nil {
			return err
		}
	}
	return nil
}

func (c *cluster) convergedGroup(up []*node) error {
	var want []string
	inc := map[string]uint32{}
	meta := map[string][]byte{}
	for _, n := range up {
		want = append(want, n.name)
		if s, ok := n.ml.nodeMap[n.name]; ok {
			inc[n.name], meta[n.name] = s.Incarnation, s.Meta
		}
	}
	slices.Sort(want)
	for _, n := range up {
		var got []string
		var wrong []string
		for name, s := range n.ml.nodeMap {
			if s.DeadOrLeft() {
				continue
			}
			got = append(got, name)
			if s.State != StateAlive {
				wrong = append(wrong, fmt.Sprintf("%s suspect", name))
			} else if i, ok := inc[name]; ok && s.Incarnation < i && c.k.pushPullOff {
				// Push-pull off: no anti-entropy, so an alive (a refutation,
				// an update) that gossip's retransmit limit didn't carry to
				// every node stays missing until the next (round 2, A9: a
				// residue past ~16 nodes; the docs offer push-pull for
				// convergence across larger clusters). Counted; membership
				// stays strict, and a stale death is still C18.
				c.h.Sometimes("C5 weakened: push-pull off, an alive's incarnation didn't reach every node")
			} else if i, ok := inc[name]; ok && s.Incarnation > i && c.k.pushPullOff {
				// N2 (DST.md 14, by design) with push-pull off: a restarted
				// process doesn't know its predecessor's incarnation, others
				// hold the higher one alive, and without push-pull it never
				// learns it to refute above it (hunt seed 982). Membership
				// is right; counted.
				c.h.Sometimes("C5 weakened: push-pull off, a process behind its own incarnation (N2)")
			} else if ok && s.Incarnation != i {
				wrong = append(wrong, fmt.Sprintf("%s at incarnation %d, it says %d", name, s.Incarnation, i))
			} else if nd := c.byName[name]; ok && !bytes.Equal(s.Meta, meta[name]) && !c.k.pushPullOff && nd != nil && metaBoot(s.Meta) < nd.boot && !c.pairExchanged(n, nd) && !dstbugs.Bug("harness-no-n2-pair-mask") {
				// N2's other form with push-pull on (round 3's join flood,
				// seeds 73, 78, 158): only this observer holds the stale
				// entry, and it clears only when the node merges this
				// observer's state and refutes. It hasn't since the entry
				// last changed: counted. Once it has and the entry
				// survives, C5 fails.
				c.h.Sometimes("C5 weakened: push-pull on, an earlier process's alive held at the current one's incarnation, the pair not yet exchanged (N2)")
			} else if nd := c.byName[name]; ok && !bytes.Equal(s.Meta, meta[name]) && c.k.pushPullOff && nd != nil && metaBoot(s.Meta) < nd.boot && !dstbugs.Bug("harness-no-n2-meta-mask") {
				// N2's other form with push-pull off (round 3's join flood,
				// seeds 37, 72, ...): a restarted process reuses its
				// predecessor's incarnation with other meta; an observer
				// ignores an alive at an equal incarnation, and without
				// push-pull the process never sees the stale entry to
				// refute it. Membership is right; counted (a mask).
				c.h.Sometimes("C5 weakened: push-pull off, an earlier process's alive held at the current one's incarnation (N2)")
			} else if ok && !bytes.Equal(s.Meta, meta[name]) {
				// One incarnation, one alive message: the same meta.
				wrong = append(wrong, fmt.Sprintf("%s at incarnation %d with meta %.12q, it says %.12q", name, s.Incarnation, s.Meta, meta[name]))
			} else if nd := c.byName[name]; ok && nd != nil && s.Addr.String() != nd.ip {
				// C23 (DST.md 17, A12): one live address per name.
				wrong = append(wrong, fmt.Sprintf("C23: %s at %v, it is at %s", name, s.Addr, nd.ip))
			}
		}
		slices.Sort(got)
		want := want
		if c.k.pushPullOff {
			// Push-pull off: nothing syncs a full membership, and the agent
			// reconnects only members a process marked failed, so a member
			// a process doesn't hold at all (never learned, or reaped) is
			// counted, not failed (round 2, revising A3; DST.md 20). A
			// member held dead is still a failure (C18: #311's symptom).
			want = slices.DeleteFunc(slices.Clone(want), func(w string) bool {
				if _, held := n.ml.nodeMap[w]; held || slices.Contains(got, w) {
					return false
				}
				c.h.Sometimes("C5 weakened: push-pull off, a member not held at all")
				return true
			})
		}
		for _, w := range want { // say how each missing member is held
			if !slices.Contains(got, w) {
				if st, ok := n.ml.nodeMap[w]; ok {
					wrong = append(wrong, fmt.Sprintf("%s held %s at incarnation %d (it is at %d)", w, st.State.metricsString(), st.Incarnation, inc[w]))
				} else {
					wrong = append(wrong, fmt.Sprintf("%s unknown", w))
				}
			}
		}
		slices.Sort(wrong)
		if !slices.Equal(got, want) || len(wrong) > 0 {
			return fmt.Errorf("%s sees members %v, want %v; %s", n.name, got, want, strings.Join(wrong, ", "))
		}
	}
	return nil
}

// bounds are the seed's time bounds, from its configuration (DST.md 6):
// generous, and each sweep reports how long convergence really took, so
// they can be tightened with evidence rather than guessed.
type bounds struct {
	converge time.Duration // B: recovery start to a converged cluster
	states   time.Duration // then to converged user state: push-pull rounds
}

func (c *cluster) bounds() bounds {
	conf := c.k.config(nil, "x", "10.0.0.1", 0)
	n := len(c.nodes)
	// Two rounds of the probe list, plus the awareness score decaying from
	// its worst (one step per good probe, each probe interval scaled by it).
	aw := time.Duration(max(1, conf.AwarenessMaxMultiplier))
	probeRound := 2*time.Duration(n)*conf.ProbeInterval + aw*(aw+1)/2*conf.ProbeInterval
	suspicion := suspicionTimeout(conf.SuspicionMult, n, conf.ProbeInterval) * time.Duration(max(1, conf.SuspicionMaxTimeoutMult))
	pushPull := pushPullScale(conf.PushPullInterval, n)
	retry := time.Duration(float64(30*time.Second) * c.k.scale)
	join := time.Duration(n) * conf.TCPTimeout // a join tries every address in turn
	b := probeRound + suspicion + conf.GossipToTheDeadTime + 2*max(c.k.reconnect, retry) + 2*pushPull + 2*join + time.Second
	return bounds{converge: b, states: 3*pushPull + 2*join + time.Second}
}

// checkConvergence is C5 as a timed check: from the start of the
// recovery phase the cluster must converge within B.
func (c *cluster) checkConvergence(h *dsttest.Harness) {
	b := c.bounds()
	h.Go(func(w *dst.World) {
		for h.Phase() != dsttest.Faulty {
			w.Sleep(10 * time.Millisecond)
		}
		for h.Phase() == dsttest.Faulty {
			w.Sleep(10 * time.Millisecond)
		}
		start := w.Now()
		step := max(time.Duration(float64(50*time.Millisecond)*c.k.scale), 5*time.Millisecond)
		for {
			err := c.converged()
			if err == nil {
				took := w.Since(start)
				h.Logf("memberlist: converged %v after the faults stopped (bound %v)", took, b.converge)
				c.convergedIn, c.converged5 = took, true
				h.Sometimes("cluster converged")
				c.checkStates(h, w, b)
				return
			}
			if !w.Now().Before(c.start.Add(c.runFor - 50*time.Millisecond)) {
				h.Logf("memberlist: C5 undecided: its bound %v outlasts the recovery phase: %v", b.converge, err)
				h.Sometimes("C5 undecided: B outlasts the recovery phase")
				return
			}
			if w.Since(start) > b.converge {
				if c.spec.agentOff && c.k.pushPullOff {
					// No push-pull and no agent: nothing in the system
					// repairs a missed alive or a stale dead (no anti-entropy,
					// no reconnect), so convergence after restarts rests on
					// gossip's retransmits alone (round 2's hunt seed 146: a
					// restarted process held a node dead for good). Out of
					// contract, as D4's long isolations are; counted.
					h.Logf("memberlist: C5 not required: push-pull off and no agent: %v", err)
					h.Sometimes("C5 not required: push-pull off and no agent")
					return
				}
				if c.spec.agentOff {
					// D4: with no agent to reconnect, a side declared dead
					// comes back only if a dead message about it still
					// reaches it after the heal: isolations shorter than the
					// minimum suspicion timeout (isolationLimit). Longer ones
					// are S5 (expected, documented), counted.
					if l, limit := c.longestIsolation(), c.isolationLimit(); l > limit {
						h.Logf("memberlist: C5 not required without the agent: an isolation of %v (limit %v): %v", l, limit, err)
						h.Sometimes("C5 not required: isolated too long without the agent")
						return
					}
				}
				if c.spec.agentOff && c.mutualSplit() && (c.k.tcpOnly || c.expectedFalseDeaths() > 1e-3) {
					// S5 (DST.md 14), from the state: with no agent, two sides
					// that have each forgotten the other never re-merge, and
					// here no long partition made them (D4's case above) but
					// TCP-only writes that block, or false deaths (round 2,
					// hunt seeds 504 and 780). A one-sided forget still fails.
					h.Logf("memberlist: C5 not required: a mutual split without the agent: %v", err)
					h.Sometimes("C5 not required: a mutual split without the agent (S5)")
					return
				}
				if why := c.flapping(); why != "" {
					// Persistent gray failure, out of contract: suspicions go
					// on after the faults. C5 weakens to the right member set,
					// and drops if false deaths are expected even then.
					if c.membersRight() == nil {
						h.Logf("memberlist: members right but not all alive %v after the faults stopped (%s): %v", b.converge, why, err)
						h.Sometimes("C5 weakened: suspicions go on after the faults")
						return
					}
					if e, worst := c.deaths(true, b.converge); e > 1e-3 {
						h.Logf("memberlist: C5 not required: %.3g false deaths expected in recovery, most from %s (%s): %v", e, worst, why, c.membersRight())
						h.Sometimes("C5 not required: false deaths go on after the faults")
						return
					}
				}
				if c.unboundedFallback() {
					// N5 (DST.md 18): a probe loop waits on a dial with no
					// timeout; its node detects nothing until the dial fails.
					h.Logf("memberlist: C5 not required: a TCP fallback dialed with no timeout (N5): %v", err)
					h.Sometimes("C5 not required: a probe loop stalled on an unbounded dial (N5)")
					return
				}
				c.logLinks()
				if stale := c.staleDeath(); stale != "" {
					c.failf(C18, "a stale death, %v after the faults stopped: %s (%v)", b.converge, stale, err)
					return
				}
				if v := os.Getenv("DST_TRACE_WAIT"); v != "" { // what a node's goroutines wait on
					if nd := c.byName[v]; nd != nil {
						h.Logf("memberlist: wait trace: %s: %v", v, nd.m.Waiting())
					}
				}
				c.failf(C5, "not converged %v after the faults stopped: %v", b.converge, err)
				return
			}
			for a, t := range c.pendingUpdates {
				if !c.current(a) {
					if d := c.diedAfter(a, t); d > b.converge {
						c.failf(C13, "%s (boot %d): UpdateNode was blocked for %v before its process died", a.nd.name, a.boot, d)
						return
					}
					if !c.c13Relaxed[a] {
						c.c13Relaxed[a] = true
						h.Sometimes("C13 relaxed: an UpdateNode whose process died mid-call")
					}
					continue
				}
				if w.Since(t) > b.converge && w.Since(start) > b.converge/2 && c.metaUnsendable(a) {
					continue // N6, counted
				}
				if w.Since(t) > b.converge && w.Since(start) > b.converge/2 {
					c.failf(C13, "%s (boot %d): UpdateNode has been blocked since %v", a.nd.name, a.boot, t)
					return
				}
			}
			c.markStaleDeath()
			w.Sleep(step)
		}
	})
}

// staleDeath is C18 (DST.md 17, A3; #311): where convergence is required
// (C5 at its bound B, C19 at the end) and fails, whether it is because a
// running process holds another running node dead, or has forgotten it
// (reaped it, dead): a stale death (a dead
// message about an earlier process of the node that never reached the
// new one, so it never refuted; with equal incarnations, C5 can't tell
// the processes apart, so it may pass in between). B allows two push-pull
// and two reconnect intervals for the two to meet. It names the first
// such pair, or is "".
func (c *cluster) staleDeath() string {
	for _, o := range c.running() {
		for _, x := range c.running() {
			if o == x || !c.together(o, x) {
				continue
			}
			st, ok := o.ml.nodeMap[x.name]
			if !ok && c.reaped[procKey{o.name, o.boot, x.name}] && !c.k.pushPullOff {
				return fmt.Sprintf("%s (boot %d) has forgotten %s (boot %d, up since %v)", o.name, o.boot, x.name, x.boot, x.started.Sub(c.start))
			}
			if ok && st.State == StateDead {
				return fmt.Sprintf("%s (boot %d) holds %s (boot %d, up since %v) dead at incarnation %d since %v", o.name, o.boot, x.name, x.boot, x.started.Sub(c.start), st.Incarnation, st.StateChange.Sub(c.start))
			}
		}
	}
	return ""
}

// checkRevival is C19's first half (DST.md 17, A4; #312): once every
// process running when a machine was lost for good holds it dead, left or
// not at all (C6's detection, no process excused), a process that has held it so since never
// holds it alive again: nothing of it is left to come back. Upstream's
// push-pull carries third parties' state, so a process that forgot a dead
// node can learn it alive again from one that didn't (#312).
func (c *cluster) checkRevival(k procKey, who string, s *nodeState, ok bool) {
	at, lost := c.lostAt[k.subject]
	if !lost {
		return
	}
	if os.Getenv("DST_TRACE_C19") != "" {
		st := "forgotten"
		if ok {
			st = fmt.Sprintf("%s at %d", s.State.metricsString(), s.Incarnation)
		}
		c.h.Logf("memberlist: C19 trace: %s now holds lost %s %s (notAlive %v)", who, k.subject, st, c.notAlive[k])
	}
	if _, gone := c.gone[k.subject]; !gone {
		if !c.allDetected(k.subject, at) {
			// #312's mechanism, before C19 applies: a process that held
			// the lost node dead or forgot it learns it alive again from
			// one that still holds it so (push-pull carries third
			// parties). Counted.
			if !ok || s.DeadOrLeft() {
				c.notAliveEarly[k] = true
			} else if c.notAliveEarly[k] {
				delete(c.notAliveEarly, k)
				c.h.Sometimes("#312: a lost node held alive again by a process that had held it dead or forgotten it")
			}
			return
		}
		// From now on: every process that has held it not alive so.
		c.gone[k.subject] = c.h.World().Now()
		for _, n := range c.running() {
			if st, ok := n.ml.nodeMap[k.subject]; !ok || st.DeadOrLeft() {
				c.notAlive[procKey{n.name, n.boot, k.subject}] = true
			}
		}
	}
	if !ok || s.DeadOrLeft() {
		c.notAlive[k] = true
		return
	}
	if !c.notAlive[k] && os.Getenv("DST_TRACE_C19") != "" {
		c.h.Logf("memberlist: C19 trace: %s holds %s %s at incarnation %d, %v after the detection, never having held it dead", who, k.subject, s.State.metricsString(), s.Incarnation, c.h.World().Now().Sub(c.gone[k.subject]))
	}
	if c.notAlive[k] {
		// State sent before the detection may still arrive after it, and
		// is in flight, not a revival (baseline v2's hunt seed 51: a
		// join's snapshot merged after its process stalled). The bound,
		// from memberlist's code:
		//   - a push-pull's reply is read under a deadline of TCPTimeout
		//     from the exchange's start (both ends set it), so a snapshot
		//     is at most TCPTimeout old when read; the merge follows, late
		//     only by the merging process's pauses and stalls;
		//   - a gossiped alive taken before the detection leaves a queue
		//     within λ gossip rounds (each round spends one transmit), and
		//     takes up to the slowest link's added latency to arrive.
		// So: TCPTimeout + λ·GossipInterval + the slowest link's delay,
		// plus however long the observer was paused since.
		conf := c.k.config(nil, "x", "10.0.0.1", 0)
		gone, now := c.gone[k.subject], c.h.World().Now()
		grace := conf.TCPTimeout + time.Duration(retransmitLimit(conf.RetransmitMult, len(c.nodes)))*conf.GossipInterval + c.slowestLink()
		if o := c.byName[k.observer]; o != nil {
			grace += pausedFor(o.m.Timeline().Of(dsttest.Paused).Intervals(), gone.Add(-conf.TCPTimeout), now)
		}
		if os.Getenv("DST_TRACE_C19") != "" {
			c.h.Logf("memberlist: C19 trace: %s's revival of %s %v after the detection, grace %v", who, k.subject, now.Sub(gone), grace)
		}
		if now.Sub(gone) <= grace && !dstbugs.Bug("harness-no-c19-grace") {
			c.h.Logf("memberlist: C19 grace: %s holds %s %s again %v after every process detected its loss (grace %v)", who, k.subject, s.State.metricsString(), now.Sub(gone), grace)
			c.h.Sometimes("C19 not required: state sent before the detection arrived after it")
			delete(c.notAlive, k)
			return
		}
		if c.ghostPushes > 0 && !dstbugs.Fix("fix-join-in-flight") {
			// N7: a shut-down instance's Join pushed its stale state, which
			// no running process holds; upstream's, counted.
			c.h.Sometimes("C19 not required: a shut-down instance's Join pushed stale state (N7)")
			delete(c.notAlive, k)
			return
		}
		if _, held := c.last[k]; !held && !dstbugs.Bug("harness-c19-no-cycle") {
			// #312's mechanism (round 3's guided control 3): a process
			// that doesn't hold the node (it reaped it, or never knew
			// it) learns it alive from a third party that holds it
			// (memberlist keeps no tombstone after a reap), here after
			// a revival C19's grace excused. Counted for one cycle; a
			// ghost still held after it fails C19 (checkGhosts: #312's
			// persistence). A process that holds it dead and takes it
			// alive still fails at once.
			c.h.Logf("memberlist: C19: %s, which didn't hold %s, holds it %s %v after the detection: #312's mechanism, one cycle allowed", who, k.subject, s.State.metricsString(), now.Sub(gone))
			c.h.Sometimes("#312's mechanism: a process not holding a detected loss learned it alive from a third party (one cycle, counted)")
			c.ghosts[k.subject] = true
			delete(c.notAlive, k)
			return
		}
		var holders []string // who else holds it alive now (the revival's source)
		for _, n := range c.running() {
			if st, ok := n.ml.nodeMap[k.subject]; ok && !st.DeadOrLeft() && n.name != k.observer {
				holders = append(holders, fmt.Sprintf("%s (boot %d) %s at %d since %v", n.name, n.boot, st.State.metricsString(), st.Incarnation, st.StateChange.Sub(c.start)))
			}
		}
		c.failf(C19, "%s holds %s, lost for good and detected by every process, %s again at incarnation %d (also held so by %v)", who, k.subject, s.State.metricsString(), s.Incarnation, holders)
	}
}

// endCheck is C19's second half: a cluster that converged in
// the recovery phase (C5, strictly) is still converged when it ends;
// nothing revives a gone process or kills a live one after that. Not
// required where suspicions go on after the faults (C5's tiers).
func (c *cluster) endCheck(k check) error {
	if !c.endDone {
		c.endDone = true
		c.endWhich, c.endErr = c.stillConverged()
	}
	if c.endWhich == k {
		return c.endErr
	}
	return nil
}

// stillConverged is C19's second half, diagnosed as C18 when a running
// process holds a running node dead: which check fails, and why.
func (c *cluster) stillConverged() (check, error) {
	if !c.converged5 {
		return nCheck, nil
	}
	err := c.converged()
	if err == nil {
		c.h.Sometimes("C19: still converged at the end")
		return nCheck, nil
	}
	if why := c.flapping(); why != "" {
		c.h.Sometimes("C19 not required: suspicions go on after the faults")
		return nCheck, nil
	}
	if e := c.suspectedAtEnd(); e > 1e-3 {
		// No pair flaps, but across the cluster false suspicions keep
		// starting (round 2, A9: 29 nodes probing every 21ms, each probe
		// in the latency tail past its wait 4e-4 of the time).
		c.h.Logf("memberlist: C19 not required: %.3g false suspicions expected in flight at the end: %v", e, err)
		c.h.Sometimes("C19 not required: false suspicions expected at the end")
		return nCheck, nil
	}
	if c.spec.agentOff && c.mutualSplit() && (c.k.tcpOnly || c.expectedFalseDeaths() > 1e-3) && !dstbugs.Bug("harness-no-end-split") {
		// C5's mutual-split exemption (S5, approved in round 2), for a
		// split that formed after C5 converged (round 3's hunt seed 753:
		// a suspicion of an earlier process timed out against the
		// current one at the same incarnation, N2, its dead missed it,
		// and the others reaped it). A one-sided forget still fails.
		c.h.Logf("memberlist: C19 not required: a mutual split without the agent: %v", err)
		c.h.Sometimes("C19 not required: a mutual split without the agent (S5)")
		return nCheck, nil
	}
	if os.Getenv("DST_TRACE_END") != "" {
		c.h.Logf("memberlist: end trace: agent off %v, mutual split %v, false deaths expected %.3g", c.spec.agentOff, c.mutualSplit(), c.expectedFalseDeaths())
	}
	if v := os.Getenv("DST_TRACE_END"); v != "" { // how each running process holds node v
		for _, o := range c.running() {
			if st, ok := o.ml.nodeMap[v]; ok {
				c.h.Logf("memberlist: end trace: %s (boot %d) holds %s %s at %d with meta %.8q, since %v", o.name, o.boot, v, st.State.metricsString(), st.Incarnation, st.Meta, st.StateChange.Sub(c.start))
			}
		}
	}
	c.logLinks()
	if stale := c.staleDeath(); stale != "" {
		return C18, fmt.Errorf("a stale death at the end (converged %v after the faults stopped): %s (%v)", c.convergedIn, stale, err)
	}
	return C19, fmt.Errorf("converged %v after the faults stopped, and no longer at the end: %v", c.convergedIn, err)
}

// rank orders states at one incarnation: an entry may only move up.
func rank(s NodeStateType) int {
	switch s {
	case StateAlive:
		return 0
	case StateSuspect:
		return 1
	default: // Dead and Left: terminal at an incarnation
		return 2
	}
}

// view is what one process holds about one node.
type view struct {
	inc    uint32
	state  NodeStateType
	leaver int    // held Left: the process of the node that had left
	addr   string // the address it held the node at
}

// procKey names one process (node and boot) and a node it holds.
type procKey struct {
	observer string
	boot     int
	subject  string
}

// onChange checks one node's entry in one process's node map right after
// it changed (the dstHooks.changed hook, under the node lock): C1, C2, C4
// and C9. Checking at each change, rather than every step, is the same
// check (nothing else writes the map) at a fraction of the cost.
func (c *cluster) onChange(a *agent, m *Memberlist, name string) {
	a.changes++
	k := procKey{a.nd.name, a.boot, name}
	c.changedAt[k] = c.h.World().Now()
	who := fmt.Sprintf("%s (boot %d)", a.nd.name, a.boot)
	s, ok := m.nodeMap[name]
	if ok && s.DeadOrLeft() {
		c.deadInc[k] = max(c.deadInc[k], s.Incarnation)
	}
	c.checkRevival(k, who, s, ok)
	if !ok { // reaped: its history starts afresh
		// Only if it held it: deadNode and suspectNode run the hook for a
		// node they don't know too (round 2's 1,000-seed hunt: "forgotten"
		// said of a process that never knew the node).
		if _, held := c.last[k]; held {
			c.reaped[k] = true
		}
		delete(c.last, k)
		if a.members[name] {
			c.failf(C9, "%s reaped %s while its events say it is a member", who, name)
		}
		return
	}
	if name == a.nd.name {
		c.maxInc[name] = max(c.maxInc[name], s.Incarnation)
	}
	if name == intruderName {
		// C22 (DST.md 20, A8): the intruder holds only a key the cluster
		// removed (or none, once encryption is on); a node that holds it
		// decrypted, or accepted unencrypted, what it must refuse.
		c.failf(C22, "%s holds the intruder (%s), whose traffic only a removed key (or none) protects", who, s.State.metricsString())
	}
	if o := c.byName[name]; c.k.aliveGate && o != nil && o.foreign != a.nd.foreign {
		// C26 (DST.md 20, A13; C16's second half, for alives): a node
		// whose AliveDelegate refuses the other datacenter's nodes never
		// holds one, whatever path its alive took (gossip or push-pull).
		c.failf(C26, "%s holds %s (%s), whose alive its AliveDelegate refuses", who, name, s.State.metricsString())
	}
	v := view{inc: s.Incarnation, state: s.State, addr: s.Addr.String()}
	if nd := c.byName[name]; nd != nil && c.spec.moving {
		// C23, its second half: a process that held a moved node at its
		// new address never holds it alive at another again while that
		// process of it runs (DST.md 17, A12).
		if p, seen := c.last[k]; seen && p.addr == nd.ip && v.addr != nd.ip && s.State == StateAlive && !nd.m.Dead() && !nd.shut && nd.ml != nil {
			if rank(p.state) == 2 {
				// It held the name dead or left at the new address, and an
				// alive from the old one reclaimed it: memberlist's reclaim
				// (DeadNodeReclaimTime) can't tell a stale alive of a gone
				// process from a new node. Counted; C5 (C23's first half)
				// still requires one address at the end.
				c.h.Sometimes("a dead name reclaimed by an alive from an address its node left")
			} else {
				c.failf(C23, "%s held %s at %s, where it runs, and now holds it alive at %s", who, name, nd.ip, v.addr)
			}
		}
	}
	if s.State == StateLeft {
		v.leaver = c.leaver(name, s.Incarnation)
	}
	if p, seen := c.last[k]; seen && p.state == StateLeft {
		// C10: a left node comes back only as a new process. Alive at a
		// higher incarnation passes C1; from no new process it is a ghost.
		// (At the same or a lower one, C1 reports it.)
		if s.State == StateAlive && s.Incarnation > p.inc && c.byName[name] != nil && c.byName[name].boot <= p.leaver {
			c.failf(C10, "%s held %s left (process %d left), and now holds it alive at incarnation %d with no new process of it (latest %d)", who, name, p.leaver, s.Incarnation, c.byName[name].boot)
		}
		if s.State == StateAlive {
			c.h.Sometimes("a left node came back as a new process")
		}
	}
	if p, seen := c.last[k]; seen {
		terminalSwap := rank(v.state) == 2 && rank(p.state) == 2 && v.state != p.state
		// A left node's name, or a dead one's after DeadNodeReclaimTime,
		// may be taken by a node at another address at any incarnation
		// (memberlist's reclaim; the moving class): its history starts
		// afresh.
		reclaimed := v.addr != p.addr && (p.state == StateLeft || p.state == StateDead && c.k.reclaim > 0)
		if reclaimed {
			c.h.Sometimes("a name reclaimed at a new address")
		}
		if !reclaimed && (v.inc < p.inc || v.inc == p.inc && (rank(v.state) < rank(p.state) || terminalSwap)) {
			c.failf(C1, "%s holds %s %s at incarnation %d, after %s at %d", who, name, v.state.metricsString(), v.inc, p.state.metricsString(), p.inc)
		}
	}
	c.last[k] = v
	if name == a.nd.name && s.State != StateAlive && !(m.hasLeft() && s.State == StateLeft) {
		c.failf(C2, "%s holds itself %s at incarnation %d (left %v)", who, s.State.metricsString(), s.Incarnation, m.hasLeft())
	}
	if s.State == StateLeft {
		if inc, ok := c.leftAt[name]; !ok || s.Incarnation < inc {
			c.failf(C4, "%s holds %s left at incarnation %d, but no process of %s left at or below it (leaves: %v)", who, name, s.Incarnation, name, c.leftAt)
		}
	}
	// S10's fix-s10-lock delivers no event once Shutdown began: the map
	// may move on without them then.
	if member := !s.DeadOrLeft(); member != a.members[name] && !m.closing && !m.hasShutdown() {
		c.failf(C9, "%s holds %s %s, but its events say member %v", who, name, s.State.metricsString(), a.members[name])
	}
}

// statesConverged is C11: every running process holds the same user state
// (of its own cluster, with foreign nodes split off).
func (c *cluster) statesConverged() error {
	for _, g := range c.groups() {
		if err := c.statesConvergedGroup(g); err != nil {
			return err
		}
	}
	return nil
}

func (c *cluster) statesConvergedGroup(up []*node) error {
	if len(up) == 0 {
		return nil
	}
	ref := up[0].agent.delegate
	// Keys in order: the error names the first difference, the same in
	// every replay (map order made replays of a failing seed differ).
	keys := func(m map[string]lww) []string {
		ks := make([]string, 0, len(m))
		for k := range m {
			ks = append(ks, k)
		}
		slices.Sort(ks)
		return ks
	}
	for _, n := range up[1:] {
		d := n.agent.delegate
		for _, k := range keys(ref.state) {
			if v := ref.state[k]; d.state[k] != v {
				return fmt.Errorf("%s holds %s=%v, %s holds %v", up[0].name, k, v, n.name, d.state[k])
			}
		}
		for _, k := range keys(d.state) {
			if _, ok := ref.state[k]; !ok {
				return fmt.Errorf("%s holds %s=%v, %s doesn't have it", n.name, k, d.state[k], up[0].name)
			}
		}
	}
	return nil
}

// checkDelivery is C14's delivery half, at the end: a SendReliable that
// returned nil to a process that stayed up, kept its boot and wasn't cut
// off from the sender for two TCP timeouts after the send, over links
// neither lossy nor slow (added latency under half the TCP timeout), with
// no random connection resets in the seed, was delivered. Otherwise a loss
// is only counted: S7, SendReliable returns once the bytes are written,
// and a receiver that times out reading them drops the message.
func (c *cluster) checkDelivery(h *dsttest.Harness) error {
	conf := c.k.config(nil, "x", "10.0.0.1", 0)
	keys := make([]string, 0, len(c.msgs))
	for k := range c.msgs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		m := c.msgs[k]
		if !m.reliable || !m.ok || m.got > 0 {
			continue
		}
		to, from := c.byName[m.to], c.byName[m.from]
		end := m.at.Add(2 * conf.TCPTimeout)
		fwd, back := h.Link(from.ip, to.ip), h.Link(to.ip, from.ip)
		fastLinks := fwd.Loss == 0 && back.Loss == 0 && fwd.Extra < conf.TCPTimeout/2 && back.Extra < conf.TCPTimeout/2
		clean := h.Rate("link.reset") == 0 && h.Rate("link.heal-reset") == 0 && fastLinks && to.boot == m.toBoot &&
			!overlaps(to.m.Timeline().Of(dsttest.Down).Intervals(), m.at, end) && !overlaps(h.Timeline().For(from.ip+">"+to.ip).Of(dsttest.Cut).Intervals(), m.at, end) && !overlaps(h.Timeline().For(to.ip+">"+from.ip).Of(dsttest.Cut).Intervals(), m.at, end)
		if dstbugs.Fix("fix-reliable-ack") {
			// S7's fix: nil means the receiver acked after its delegate
			// had the message, so it was delivered, whatever the path
			// (round 2, R2). The relaxation below is upstream's alone.
			return fmt.Errorf("SendReliable %q returned nil with the receiver's ack, and %s never received it", k, m.to)
		}
		if clean {
			return fmt.Errorf("SendReliable %q returned nil, and %s never received it, though it stayed up and reachable", k, m.to)
		}
		h.Logf("memberlist: S7: SendReliable %q (%s -> %s at %v) returned nil, never delivered; links +%v/+%v, loss %.2f/%.2f, TCP timeout %v", k, m.from, m.to, m.at.Sub(c.start), fwd.Extra, back.Extra, fwd.Loss, back.Loss, conf.TCPTimeout)
		h.Sometimes("SendReliable returned nil but the message was lost")
	}
	return nil
}

// overlaps reports whether any interval meets [from, to].
func overlaps(iv []dsttest.Interval, from, to time.Time) bool {
	for _, i := range iv {
		if i.From.After(to) {
			continue
		}
		if i.To.IsZero() || !i.To.Before(from) {
			return true
		}
	}
	return false
}

// checkStates is C11 once membership converged: the user states converge
// within a few push-pull rounds (and C13's watchdog: no UpdateNode left
// blocked).
func (c *cluster) checkStates(h *dsttest.Harness, w *dst.World, b bounds) {
	start := w.Now()
	limit, why := c.statesBound(b)
	if why != "" {
		c.logLinks()
		h.Logf("memberlist: user state convergence not required: %s", why)
		h.Sometimes("user state convergence not required: slow links break push-pull")
		return
	}
	for {
		err := c.statesConverged()
		if err == nil {
			h.Sometimes("user state converged")
			break
		}
		if !w.Now().Before(c.start.Add(c.runFor - 50*time.Millisecond)) {
			// The run ends inside C11's bound: undecided, counted (a check
			// goroutine that outlived the run read as a stuck workload).
			h.Logf("memberlist: C11 undecided: its bound %v outlasts the run: %v", limit, err)
			h.Sometimes("C11 undecided: its bound outlasts the run")
			return
		}
		if w.Since(start) > limit {
			c.logLinks()
			c.failf(C11, "user state not converged %v after membership did: %v", limit, err)
			return
		}
		w.Sleep(10 * time.Millisecond)
	}
	for a, t := range c.pendingUpdates {
		if c.current(a) && w.Since(t) > b.converge && !c.metaUnsendable(a) {
			c.failf(C13, "%s (boot %d): UpdateNode has been blocked since %v", a.nd.name, a.boot, t)
		}
	}
}

// statesBound is C11's bound, or why C11 doesn't hold for the seed. User
// state converges only by push-pull (gossip of a write is best effort), a
// TCP exchange that must finish within TCPTimeout; slow links stay slow in
// recovery. Over the links fast enough for it (3 round trips inside the
// timeout), the cluster must be connected; then each round a node picks a
// random peer, a fast one with chance at least minDeg/(n-1), and the state
// crosses the graph's diameter d: 2 + 3·d·⌈(n-1)/minDeg⌉ rounds.
func (c *cluster) statesBound(b bounds) (time.Duration, string) {
	var limit time.Duration
	for _, g := range c.groups() {
		l, why := c.statesBoundGroup(b, g)
		if why != "" {
			return 0, why
		}
		limit = max(limit, l)
	}
	return limit, ""
}

func (c *cluster) statesBoundGroup(b bounds, up []*node) (time.Duration, string) {
	conf := c.k.config(nil, "x", "10.0.0.1", 0)
	n := len(up)
	if n < 2 {
		return b.states, ""
	}
	if conf.PushPullInterval == 0 {
		return 0, "push-pull is off: user state spreads by gossip alone, best effort"
	}
	fast := func(x, y *node) bool {
		rt := c.h.Link(x.ip, y.ip).Extra + c.h.Link(y.ip, x.ip).Extra + c.k.rtt99
		return 3*rt < conf.TCPTimeout
	}
	minDeg, diam := n, 0
	for _, x := range up {
		deg := 0
		for _, y := range up {
			if x != y && fast(x, y) {
				deg++
			}
		}
		minDeg = min(minDeg, deg)
		// BFS from x over fast links.
		dist := map[*node]int{x: 0}
		q := []*node{x}
		for len(q) > 0 {
			u := q[0]
			q = q[1:]
			for _, v := range up {
				if _, seen := dist[v]; !seen && v != u && fast(u, v) {
					dist[v] = dist[u] + 1
					q = append(q, v)
				}
			}
		}
		if len(dist) < n {
			return 0, fmt.Sprintf("%s reaches %d of %d running nodes over links fast enough for push-pull (TCP timeout %v)", x.name, len(dist), n, conf.TCPTimeout)
		}
		for _, d := range dist {
			diam = max(diam, d)
		}
	}
	rounds := 2 + 3*diam*((n-1+minDeg-1)/minDeg)
	pushPull := pushPullScale(conf.PushPullInterval, len(c.nodes))
	return time.Duration(rounds)*pushPull + b.states - 3*pushPull, ""
}

// membersRight is C5's weaker form: every running node holds exactly the
// running nodes as members (alive or suspect).
func (c *cluster) membersRight() error {
	for _, g := range c.groups() {
		if err := c.membersRightGroup(g); err != nil {
			return err
		}
	}
	return nil
}

func (c *cluster) membersRightGroup(up []*node) error {
	var want []string
	for _, n := range up {
		want = append(want, n.name)
	}
	slices.Sort(want)
	for _, n := range up {
		var got []string
		for name, s := range n.ml.nodeMap {
			if !s.DeadOrLeft() {
				got = append(got, name)
			}
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			return fmt.Errorf("%s sees members %v, want %v", n.name, got, want)
		}
	}
	return nil
}

// isolationLimit is the longest isolation the cluster heals from without
// the agent (D4): the minimum suspicion timeout. A node declared dead
// during an isolation hears of it only from the dead message's λ
// transmissions, spent within a few gossip intervals of the declaration;
// after the heal nothing else reaches it (gossip only carries queued
// broadcasts, dead nodes aren't probed, push-pull picks live peers), so
// GossipToTheDeadTime doesn't extend the window (DST.md 7, N3; the
// baseline's AgentOff seed 97).
func (c *cluster) isolationLimit() time.Duration {
	return c.minSuspicion()
}

// longestIsolation is the longest cut between two nodes, or pause, in the
// run so far (an open one counts to now).
func (c *cluster) longestIsolation() time.Duration {
	now := c.h.World().Now()
	length := func(iv []dsttest.Interval) time.Duration {
		var l time.Duration
		for _, i := range iv {
			to := i.To
			if to.IsZero() {
				to = now
			}
			l = max(l, to.Sub(i.From))
		}
		return l
	}
	var l time.Duration
	for _, a := range c.nodes {
		l = max(l, length(a.m.Timeline().Of(dsttest.Paused).Intervals()))
		for _, b := range c.nodes {
			if a != b {
				l = max(l, length(c.h.Timeline().For(a.ip+">"+b.ip).Of(dsttest.Cut).Intervals()))
			}
		}
	}
	return l
}

// current reports whether a is its node's current process, on a machine
// that is up: an UpdateNode of a crashed or killed process never returns,
// and C13 doesn't wait for it.
func (c *cluster) current(a *agent) bool {
	return a.nd.agent == a && !a.nd.m.Dead() && !a.nd.shut
}

// diedAfter is how long after t a's process died: its machine's first
// downtime from t on (0 if none: then it isn't dead, or not from a crash).
func (c *cluster) diedAfter(a *agent, t time.Time) time.Duration {
	for _, iv := range a.nd.m.Timeline().Of(dsttest.Down).Intervals() {
		if !iv.From.Before(t) {
			return iv.From.Sub(t)
		}
	}
	return 0
}

// slowestLink is the largest added latency of any link (gray failure).
func (c *cluster) slowestLink() time.Duration {
	var d time.Duration
	for _, a := range c.nodes {
		for _, b := range c.nodes {
			if a != b {
				d = max(d, c.h.Link(a.ip, b.ip).Extra)
			}
		}
	}
	return d
}

// pausedFor is how long the intervals cover of [from, to].
func pausedFor(iv []dsttest.Interval, from, to time.Time) time.Duration {
	var d time.Duration
	for _, i := range iv {
		end := i.To
		if end.IsZero() || end.After(to) {
			end = to
		}
		start := i.From
		if start.Before(from) {
			start = from
		}
		if end.After(start) {
			d += end.Sub(start)
		}
	}
	return d
}

// metaUnsendable reports whether a's pending UpdateNode waits on an alive
// message no gossip packet can hold (N6, DST.md 19): meta near
// MetaMaxSize with a small UDPBufferSize. Upstream it then waits for good
// (with no timeout): counted in the default build; with the candidate fix
// UpdateNode errors at once, so a wait is a failure.
func (c *cluster) metaUnsendable(a *agent) bool {
	if dstbugs.Fix("fix-meta-fits-packet") || a.ml == nil {
		return false
	}
	if a.ml.aliveFitsPacket(&alive{Incarnation: a.ml.incarnation.Load(), Node: a.nd.name, Addr: []byte{10, 0, 0, 1}, Port: dstPort, Meta: a.delegate.meta, Vsn: a.ml.config.BuildVsnArray()}) == nil {
		return false
	}
	c.h.Sometimes("N6: an UpdateNode waits on an alive no gossip packet holds")
	return true
}

// markStaleDeath counts #311's symptom short of C18 (round 2, R1): in
// recovery, a running process has held another node dead, for longer than
// a push-pull interval, while that node's current process ran the whole
// time. Push-pull is what should have carried the refutation.
func (c *cluster) markStaleDeath() {
	pp := c.k.config(nil, "x", "10.0.0.1", 0).PushPullInterval
	if pp == 0 {
		return
	}
	now := c.h.World().Now()
	for _, o := range c.running() {
		for _, x := range c.running() {
			if o == x || !c.together(o, x) {
				continue
			}
			if st, ok := o.ml.nodeMap[x.name]; ok && st.State == StateDead && x.started.Before(st.StateChange) && now.Sub(st.StateChange) > pp {
				c.h.Sometimes("a stale death outlived a push-pull interval")
				return
			}
		}
	}
}

// mutualSplit reports whether the running nodes of a group fall into
// parts none of which holds a node of another alive or suspect, either
// way: each side has forgotten (or holds dead) the other.
func (c *cluster) mutualSplit() bool {
	for _, g := range c.groups() {
		if len(g) < 2 {
			continue
		}
		seen := map[*node]bool{g[0]: true}
		queue := []*node{g[0]}
		for len(queue) > 0 {
			a := queue[0]
			queue = queue[1:]
			for _, b := range g {
				if seen[b] {
					continue
				}
				sa, oka := a.ml.nodeMap[b.name]
				sb, okb := b.ml.nodeMap[a.name]
				if oka && !sa.DeadOrLeft() || okb && !sb.DeadOrLeft() {
					seen[b] = true
					queue = append(queue, b)
				}
			}
		}
		if len(seen) < len(g) {
			return true
		}
	}
	return false
}

// expectedFalseDeaths is C8's envelope: the false deaths expected over
// the run.
func (c *cluster) expectedFalseDeaths() float64 {
	e, _ := c.falseDeaths()
	return e
}

// checkGhosts is C19 for #312's persistence: a lost node every process
// detected is held alive or suspect by no running process once one
// cycle has passed since the detection: C19's grace, then C6's detection
// bound (a probe round and the maximum suspicion timeout: a process that
// took the ghost probes it before it suspects it), then
// GossipToTheDeadTime, plus the holder's pauses since the detection.
// Cheap: it runs only for ghosts a counted revival started, and at most
// every 10ms of simulated time.
func (c *cluster) checkGhosts() {
	if len(c.ghosts) == 0 {
		return
	}
	e := c.h.Elapsed()
	if e-c.ghostsAt < 10*time.Millisecond {
		return
	}
	c.ghostsAt = e
	now := c.start.Add(e)
	conf := c.k.config(nil, "x", "10.0.0.1", 0)
	grace := conf.TCPTimeout + time.Duration(retransmitLimit(conf.RetransmitMult, len(c.nodes)))*conf.GossipInterval + c.slowestLink()
	for name := range c.ghosts {
		gone := c.gone[name]
		for _, n := range c.running() {
			st, ok := n.ml.nodeMap[name]
			if !ok || st.DeadOrLeft() {
				continue
			}
			bound := grace + c.detectBound() + conf.GossipToTheDeadTime + pausedFor(n.m.Timeline().Of(dsttest.Paused).Intervals(), gone, now)
			if dstbugs.Bug("harness-c19-cycle-zero") {
				bound = 0 // a hand-break: any ghost outlasts the cycle
			}
			if now.Sub(gone) > bound {
				c.failf(C19, "%s (boot %d) holds %s, lost for good and detected by every process, %s at incarnation %d %v after the detection: a ghost outlasting one cycle (%v; #312)", n.name, n.boot, name, st.State.metricsString(), st.Incarnation, now.Sub(gone), bound)
				return
			}
		}
	}
}

// metaBoot is the boot an agent's meta names ("boot:seq", maybe with the
// foreign mark first; see agent.meta), or -1.
func metaBoot(m []byte) int {
	t := strings.TrimPrefix(string(m), foreignMeta)
	b, _, ok := strings.Cut(t, ":")
	if !ok {
		return -1
	}
	n, err := strconv.Atoi(b)
	if err != nil {
		return -1
	}
	return n
}

// pairExchanged reports whether node x's current process has merged a
// push-pull's state from observer o's current process since o's entry
// for x last changed: x saw o's entry, and would have refuted it.
func (c *cluster) pairExchanged(o, x *node) bool {
	at, ok := c.mergedAt[procKey{x.name, x.boot, o.name}]
	if !ok || at.Before(o.started) {
		return false
	}
	return at.After(c.changedAt[procKey{o.name, o.boot, x.name}])
}
