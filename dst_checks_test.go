package memberlist

// The checks (DST.md 6). White-box ones read each running process's node
// map directly: Always invariants run between scheduling steps, when no
// goroutine holds a lock.

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// converged is C5: every running node sees exactly the running nodes, all
// alive, with the incarnation each holds for itself.
func (c *cluster) converged() error {
	up := c.running()
	var want []string
	inc := map[string]uint32{}
	for _, n := range up {
		want = append(want, n.name)
		if s, ok := n.ml.nodeMap[n.name]; ok {
			inc[n.name] = s.Incarnation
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
			} else if i, ok := inc[name]; ok && s.Incarnation != i {
				wrong = append(wrong, fmt.Sprintf("%s at incarnation %d, it says %d", name, s.Incarnation, i))
			}
		}
		slices.Sort(got)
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
	return bounds{converge: b}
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
				c.convergedIn = took
				h.Sometimes("cluster converged")
				return
			}
			if w.Since(start) > b.converge {
				h.Failf("C5: not converged %v after the faults stopped: %v", b.converge, err)
				return
			}
			w.Sleep(step)
		}
	})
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
	inc   uint32
	state NodeStateType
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
	k := procKey{a.nd.name, a.boot, name}
	who := fmt.Sprintf("%s (boot %d)", a.nd.name, a.boot)
	s, ok := m.nodeMap[name]
	if !ok { // reaped: its history starts afresh
		delete(c.last, k)
		if a.members[name] {
			c.h.Failf("C9: %s reaped %s while its events say it is a member", who, name)
		}
		return
	}
	v := view{s.Incarnation, s.State}
	if p, seen := c.last[k]; seen {
		terminalSwap := rank(v.state) == 2 && rank(p.state) == 2 && v.state != p.state
		if v.inc < p.inc || v.inc == p.inc && (rank(v.state) < rank(p.state) || terminalSwap) {
			c.h.Failf("C1: %s holds %s %s at incarnation %d, after %s at %d", who, name, v.state.metricsString(), v.inc, p.state.metricsString(), p.inc)
		}
	}
	c.last[k] = v
	if name == a.nd.name && s.State != StateAlive && !(m.hasLeft() && s.State == StateLeft) {
		c.h.Failf("C2: %s holds itself %s at incarnation %d (left %v)", who, s.State.metricsString(), s.Incarnation, m.hasLeft())
	}
	if s.State == StateLeft {
		if inc, ok := c.leftAt[name]; !ok || s.Incarnation < inc {
			c.h.Failf("C4: %s holds %s left at incarnation %d, but no process of %s left at or below it (leaves: %v)", who, name, s.Incarnation, name, c.leftAt)
		}
	}
	if member := !s.DeadOrLeft(); member != a.members[name] {
		c.h.Failf("C9: %s holds %s %s, but its events say member %v", who, name, s.State.metricsString(), a.members[name])
	}
}
