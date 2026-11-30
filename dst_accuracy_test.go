package memberlist

// Accuracy (DST.md 6, C7 and C8; decision D5): where memberlist itself
// declares a node dead, when a suspicion times out.
//
// C7, the suspicion floor, always: a suspicion never times out sooner
// than Lifeguard's timeout for the confirmations it got,
// max(min, max - (max-min)·log(c+1)/log(k+1)) (min if k < 1), give or
// take the timer's millisecond rounding and the machine's clock rate.
//
// C8, strict accuracy, only inside the seed's envelope: no healthy node
// is declared dead. The envelope is the Lifeguard math, applied to the
// seed's links and machines (drawn once per seed): the expected number of
// false deaths over the run is at most 1e-3, where
//
//   - a probe of j by i fails only if the direct ping (UDP both ways, and
//     both slow-link delays inside the probe timeout, or the probe
//     interval if shorter), the TCP fallback (protocol 3 or above on both,
//     TCP pings on, inside the rest of the probe interval, or a whole one
//     with #149's fix; any segment loss or reset counted fatal) and all k
//     indirect probes (four datagrams through a random peer) fail;
//   - a suspicion becomes a death if all λ transmissions of i's suspect
//     message, or all λ of j's refutation, are lost, where λ is
//     memberlist's retransmit limit, RetransmitMult·⌈log10(n+1)⌉, each to
//     a random peer; or if the refutation's epidemic misses a node that
//     holds the suspicion: each node relays it λ times to random peers,
//     so a given node misses all ~nλ sends with probability about
//     e^(-λ·n/(n-1)·(1-p)), p the mean datagram loss (the epidemic's
//     residue: memberlist's broadcasts are probabilistic, as its
//     RetransmitMult doc says), and any of the n-1 others may hold the
//     suspicion. Push-pull is ignored, which only helps: the envelope is
//     conservative;
//   - a slow machine's stalls lose a ping when one outlasts the time left.
//
// Per declaration, the timeline excuses it: the accused or the suspecter
// down or paused, or any link to or from either cut, within the window before
// it (the maximum suspicion timeout plus the awareness-scaled probe
// interval plus a push-pull interval: stale Dead state from push-pull is
// merged as a suspicion), or the accused's process younger than the
// window, or gone.
//
// Declarations outside the envelope are counted, not failed. Each sweep
// reports the share of seeds inside it (D5: at least ~30%).

import (
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dstbugs"
	"github.com/prince776/go-dst-kit/dsttest"
)

// declaration is one suspicion timing out.
type declaration struct {
	at                 time.Time // true time
	suspecter, accused string
	accusedBoot        int
	accusedShut        bool
	accusedMoved       bool // the suspecter held it at an address it no longer runs at
	accusedStarted     time.Time
	window             time.Duration
	pushPull           time.Duration // the part of window that covers stale state from push-pull
}

// floor is Lifeguard's timeout after c of k confirmations (C7).
func floor(c, k int, min, max time.Duration) time.Duration {
	if k < 1 {
		return min
	}
	frac := math.Log(float64(c)+1) / math.Log(float64(k)+1)
	return time.Duration(float64(max) - frac*float64(max-min))
}

// onDeclared is the dstHooks.declared hook.
func (c *cluster) onDeclared(a *agent, name string, inc uint32, conf, k int, elapsed, min, max time.Duration) {
	want := floor(conf, k, min, max)
	if want < min {
		want = min
	}
	if slack := time.Millisecond + want/500; elapsed < want-slack {
		c.failf(C7, "%s (boot %d) declared %s dead %v after suspecting it, under the floor %v (%d of %d confirmations, min %v, max %v)", a.nd.name, a.boot, name, elapsed, want, conf, k, min, max)
	}
	c.h.Sometimes("a suspicion timed out")
	if conf >= k && k > 0 {
		c.h.Sometimes("a suspicion timed out fully confirmed")
	}
	nd := c.byName[name]
	if nd == nil {
		return
	}
	if a.ml.hasShutdown() {
		// A process that shut down keeps its timers (DST.md 7, N1): its
		// declaration reaches no one.
		c.h.Sometimes("a shut-down process's suspicion timed out")
		return
	}
	if os.Getenv("DST_TRACE_C8") != "" {
		c.h.Logf("memberlist: C8 trace: %s declared %s dead; %s: %v; %s: %v; slow %v %v; links %+v %+v; ips %s %s", a.nd.name, name, name, nd.m.Waiting(), a.nd.name, a.nd.m.Waiting(), nd.m.Faulted("host.slow"), a.nd.m.Faulted("host.slow"), c.h.Link(a.nd.ip, nd.ip), c.h.Link(nd.ip, a.nd.ip), a.nd.ip, nd.ip)
	}
	conf0 := c.k.config(nil, "x", "10.0.0.1", 0)
	c.declared = append(c.declared, declaration{
		at: c.h.World().Now(), suspecter: a.nd.name, accused: name,
		accusedBoot: nd.boot, accusedShut: nd.shut || nd.ml == nil || nd.ml.hasLeft(), accusedStarted: nd.started,
		accusedMoved: a.ml.nodeMap[name] != nil && a.ml.nodeMap[name].Addr.String() != nd.ip,
		// A suspicion can come from stale state: memberlist merges a remote
		// Dead from push-pull as a suspicion, so a partition's declarations
		// travel on for a push-pull interval after it heals.
		window:   max + conf0.ProbeInterval*time.Duration(1+conf0.AwarenessMaxMultiplier) + pushPullScale(conf0.PushPullInterval, len(c.nodes)),
		pushPull: pushPullScale(conf0.PushPullInterval, len(c.nodes)),
	})
}

// minSuspicion is the seed's minimum suspicion timeout, for all n nodes.
func (c *cluster) minSuspicion() time.Duration {
	conf := c.k.config(nil, "x", "10.0.0.1", 0)
	return suspicionTimeout(conf.SuspicionMult, len(c.nodes), conf.ProbeInterval)
}

// probeModel is the Lifeguard math over the seed's links and machines:
// pFail(i, j) is the chance a probe of j by i fails every way, and
// lostAll(a) the chance all λ gossip transmissions from a are lost. In
// recovery only what outlasts the faults counts (slow links and
// machines; loss, UDP blocks and resets end with the fault phase).
type probeModel struct {
	pFail   func(i, j *node) float64
	lostAll func(a *node) float64
	missed  float64 // some holder of a suspicion misses the refutation
}

func (c *cluster) model(recovery bool) probeModel {
	h := c.h
	conf := c.k.config(nil, "x", "10.0.0.1", 0)
	n := len(c.nodes)
	pt, pi, rtt := conf.ProbeTimeout, conf.ProbeInterval, c.k.rtt99
	fallback := pi - pt // the TCP fallback's time: what's left of the probe interval
	if dstbugs.Fix("fix-fallback-deadline") {
		fallback = pi // #149's fix: a probe interval from its own start
	}
	ms := c.minSuspicion()
	lam := float64(retransmitLimit(conf.RetransmitMult, n))
	udpLoss, reset := c.h.Rate("link.udp-loss"), c.h.Rate("link.reset")
	if recovery {
		udpLoss, reset = 0, 0
	}
	link := func(a, b *node) dsttest.LinkInfo {
		l := h.Link(a.ip, b.ip)
		if recovery {
			l.Loss, l.UDPBlocked = 0, false
			return l
		}
		// Over the run, a node that moved used its earlier machines'
		// links too: the worst of every pair of addresses (round 3's
		// guided control, path 10/@60:2612478754707301304!: node3's
		// links from 10.0.0.3 were slow, and it ended at 10.0.0.1).
		if dstbugs.Bug("harness-c8-current-links") {
			return l
		}
		for _, x := range c.addrsOf(a) {
			for _, y := range c.addrsOf(b) {
				o := h.Link(x, y)
				l.Extra, l.Loss, l.UDPBlocked = max(l.Extra, o.Extra), max(l.Loss, o.Loss), l.UDPBlocked || o.UDPBlocked
			}
		}
		return l
	}
	pd := func(a, b *node) float64 { // a datagram a->b is lost
		if c.k.tcpOnly {
			// A packet is a dial and a write: a reset at either loses it.
			return 1 - (1-reset)*(1-reset)
		}
		l := link(a, b)
		if l.UDPBlocked {
			return 1
		}
		return 1 - (1-l.Loss)*(1-udpLoss)
	}
	pg := func(a, b *node) float64 { // a gossip datagram a->b is lost or too late
		if link(a, b).Extra > ms/2 {
			return 1
		}
		return pd(a, b)
	}
	rt := func(a, b *node) time.Duration { return link(a, b).Extra + link(b, a).Extra }
	// late(k, x) is the chance k writes' latencies (MinLatency plus an
	// exponential tail, capped at 10x its mean) add up to more than x:
	// the tail past the operator's p99, which a probe whose wait barely
	// covers it hits (round 2, A9: 32 nodes probing every 21ms hit it
	// several times a recovery).
	late := func(k int, x time.Duration) float64 {
		if c.k.tcpOnly {
			k *= 3 // each packet a handshake and a write
		}
		x -= time.Duration(k) * c.h.Settings().MinLatency
		if x <= 0 {
			return 1
		}
		if c.h.Settings().MeanLatency <= 0 {
			return 0
		}
		y := float64(x) / float64(c.h.Settings().MeanLatency)
		if y >= 10*float64(k) {
			return 0
		}
		term, sum := 1.0, 1.0
		for i := 1; i < k; i++ {
			term *= y / float64(i)
			sum += term
		}
		return math.Min(1, sum*math.Exp(-y))
	}
	stall := func(a *node, budget time.Duration) float64 { // a stall of a outlasts budget
		if !c.wasSlow(a, recovery) || c.h.FaultSettings("host.slow").Lasting <= 0 {
			return 0
		}
		budget = max(budget, 0)
		duty := float64(c.h.FaultSettings("host.slow").Lasting) / float64(c.h.FaultSettings("host.slow").Lasting+c.h.FaultSettings("host.slow").Every)
		return duty * math.Exp(-float64(budget)/float64(c.h.FaultSettings("host.slow").Lasting))
	}
	ok := func(ps ...float64) float64 { // all succeed
		r := 1.0
		for _, p := range ps {
			r *= 1 - p
		}
		return r
	}
	m := probeModel{}
	m.lostAll = func(a *node) float64 {
		if n < 2 {
			return 0
		}
		sum := 0.0
		for _, b := range c.nodes {
			if b != a {
				sum += pg(a, b)
			}
		}
		return math.Pow(sum/float64(n-1), lam)
	}
	if n >= 2 {
		sum := 0.0
		for _, a := range c.nodes {
			for _, b := range c.nodes {
				if a != b {
					sum += pg(a, b)
				}
			}
		}
		residue := math.Exp(-lam * float64(n) / float64(n-1) * (1 - sum/float64(n*(n-1))))
		m.missed = math.Min(1, float64(n-1)*residue)
	}
	m.pFail = func(i, j *node) float64 {
		wait := min(pt, pi) // the ack handler expires at the probe interval
		direct := 1 - ok(pd(i, j), pd(j, i), stall(j, wait-rtt), late(2, wait-rt(i, j)))
		tcp := 1.0
		if !conf.DisableTcpPings && c.k.protocol[i.i] >= 3 && c.k.protocol[j.i] >= 3 {
			tcp = 1 - ok(link(i, j).Loss, link(j, i).Loss, reset, reset, reset, reset, stall(j, fallback-rtt), late(4, fallback-2*rt(i, j)))
		}
		indirect := 1.0
		if kk := min(conf.IndirectChecks, n-2); kk > 0 {
			sum := 0.0
			for _, m := range c.nodes {
				if m == i || m == j {
					continue
				}
				sum += 1 - ok(pd(i, m), pd(m, j), pd(j, m), pd(m, i), stall(m, pi-pt-rtt), stall(j, pi-pt-rtt), late(4, pi-pt-rt(i, m)-rt(m, j)))
			}
			indirect = math.Pow(sum/float64(n-2), float64(kk))
		}
		return direct * tcp * indirect
	}
	return m
}

// falseDeaths is the expected number of false deaths over the run, and
// the pair that contributes most.
func (c *cluster) falseDeaths() (float64, string) { return c.deaths(false, c.runFor) }

// deaths is the expected number of false deaths over d, in recovery or
// over the whole run.
func (c *cluster) deaths(recovery bool, d time.Duration) (float64, string) {
	n := len(c.nodes)
	if n < 2 {
		return 0, ""
	}
	pi := c.k.config(nil, "x", "10.0.0.1", 0).ProbeInterval
	m := c.model(recovery)
	probes := float64(d) / float64(pi) / float64(n-1) // probes of each node by each other
	total, worst, worstE := 0.0, "", 0.0
	for _, i := range c.nodes {
		for _, j := range c.nodes {
			if i == j {
				continue
			}
			p := m.pFail(i, j)
			e := probes * p * (1 - (1-m.lostAll(i))*(1-m.lostAll(j))*(1-m.missed))
			total += e
			if e > worstE {
				worstE, worst = e, fmt.Sprintf("%s probing %s (fails %.3f)", i.name, j.name, p)
			}
		}
	}
	return total, worst
}

// flapping says whether suspicions go on after the faults: some probe
// still fails more than one time in a thousand (persistent gray failure,
// out of memberlist's contract that ProbeTimeout covers the RTT).
func (c *cluster) flapping() string {
	m := c.model(true)
	for _, i := range c.nodes {
		for _, j := range c.nodes {
			if i != j {
				if p := m.pFail(i, j); p > 1e-3 {
					return fmt.Sprintf("%s's probes of %s fail %.3f of the time after the faults", i.name, j.name, p)
				}
			}
		}
	}
	return ""
}

// excused says why a declaration is not held to strict accuracy ("" if
// it is): the timeline around it.
func (c *cluster) excused(d declaration) string {
	from := d.at.Add(-d.window)
	acc, sus := c.byName[d.accused], c.byName[d.suspecter]
	switch {
	case d.accusedShut:
		return "the accused had left"
	case d.accusedMoved:
		return "the accused had moved: its process at that address was gone"
	case d.accusedStarted.After(from):
		return "the accused's process was young"
	case overlaps(acc.m.Timeline().Of(dsttest.Down).Intervals(), from, d.at), overlaps(sus.m.Timeline().Of(dsttest.Down).Intervals(), from, d.at):
		return "a machine was down"
	case overlaps(acc.m.Timeline().Of(dsttest.Paused).Intervals(), from, d.at), overlaps(sus.m.Timeline().Of(dsttest.Paused).Intervals(), from, d.at):
		return "a machine was paused"
	case c.cutAny(acc, from, d.at), c.cutAny(sus, from, d.at):
		// A suspicion can start at a third node cut off from the accused
		// and spread; its refutation can need paths through others.
		return "a link of the accused or the suspecter was cut"
	case acc.boot != d.accusedBoot:
		return "the accused restarted"
	case c.k.pushPullOff && c.declaredBefore(d, from):
		// A join's push-pull carries a remote Dead, which mergeState takes
		// as a suspicion from the merging node itself; with push-pull off
		// nothing bounds how long such a dead lives where it is held, or
		// carries the refutation to the suspecter (round 2's hunt seed 292:
		// node3's dead of node4 at 9.2s, merged by node1's join at 11.7s,
		// node4's refutation missed node1). The window can't cover it, so
		// a copy is excused when the declaration it can come from was
		// itself excused: a derived copy of an allowed declaration.
		return "a stale dead carried by a join (push-pull off)"
	}
	return ""
}

// declaredBefore reports whether another process declared the same
// process of the accused (its boot) dead before t, and that declaration
// was itself excused: an allowed dead of it that a join can carry.
func (c *cluster) declaredBefore(d declaration, t time.Time) bool {
	for _, e := range c.declared {
		if e.accused == d.accused && e.accusedBoot == d.accusedBoot && e.suspecter != d.suspecter && e.at.Before(t) {
			if why := c.excused(e); why != "" {
				c.h.Logf("memberlist: C8: %s's dead of %s at %v copies %s's at %v, excused: %s", d.suspecter, d.accused, d.at.Sub(c.start), e.suspecter, e.at.Sub(c.start), why)
				return true
			}
		}
	}
	return false
}

// checkAccuracy is C8, at the end of the run, when the timeline is known.
func (c *cluster) checkAccuracy(*dst.World) error {
	c.logLinks()
	if e, worst := c.falseDeaths(); e > 1e-3 {
		c.h.Logf("memberlist: outside the accuracy envelope: %.3g false deaths expected, most from %s", e, worst)
		c.h.Sometimes("seed outside the accuracy envelope")
		return nil
	}
	c.h.Sometimes("seed inside the accuracy envelope")
	for _, d := range c.declared {
		if why := c.excused(d); why != "" {
			c.h.Sometimes("a declaration excused: " + why)
			short := d
			short.window -= d.pushPull
			if c.excused(short) == "" {
				c.h.Sometimes("C8 relaxed: excused only by the push-pull interval")
			}
			continue
		}
		return fmt.Errorf("%s declared %s dead at %v, healthy and reachable for the %v before, inside the accuracy envelope", d.suspecter, d.accused, d.at.Sub(c.start), d.window)
	}
	return nil
}

// logLinks logs the seed's gray links (they are drawn when the faults
// start).
func (c *cluster) logLinks() {
	h := c.h
	if h.Rate("link.slow")+h.Rate("link.lossy")+h.Rate("link.udp-block") > 0 {
		var b strings.Builder
		for _, x := range c.nodes {
			for _, y := range c.nodes {
				if l := h.Link(x.ip, y.ip); x != y && (l.Extra > 0 || l.Loss > 0 || l.UDPBlocked) {
					fmt.Fprintf(&b, " %s->%s{+%v loss %.2f udp blocked %v}", x.name, y.name, l.Extra, l.Loss, l.UDPBlocked)
				}
			}
		}
		h.Logf("memberlist: links:%s", b.String())
	}
}

// cutAny reports whether any link to or from n was cut in [from, to].
func (c *cluster) cutAny(n *node, from, to time.Time) bool {
	for _, o := range c.nodes {
		if o != n && (overlaps(c.h.Timeline().For(n.ip+">"+o.ip).Of(dsttest.Cut).Intervals(), from, to) || overlaps(c.h.Timeline().For(o.ip+">"+n.ip).Of(dsttest.Cut).Intervals(), from, to)) {
			return true
		}
	}
	return false
}

// suspectedAtEnd is the expected number of false suspicions in flight at
// any moment of recovery: failed probes per second, over all pairs, times
// the longest a suspicion lasts.
func (c *cluster) suspectedAtEnd() float64 {
	n := len(c.nodes)
	if n < 2 {
		return 0
	}
	conf := c.k.config(nil, "x", "10.0.0.1", 0)
	m := c.model(true)
	rate := 0.0 // failed probes per second
	for _, i := range c.nodes {
		for _, j := range c.nodes {
			if i != j {
				rate += m.pFail(i, j) / conf.ProbeInterval.Seconds() / float64(n-1)
			}
		}
	}
	last := c.minSuspicion() * time.Duration(max(1, conf.SuspicionMaxTimeoutMult))
	return rate * last.Seconds()
}

// addrsOf is every address a node has run at: the ones it left, then
// its current one.
func (c *cluster) addrsOf(n *node) []string {
	return append(slices.Clone(c.wasAt[n.name]), n.ip)
}

// wasSlow reports whether a node's machine is slow, or (over the run, not
// in recovery) any machine it ran on was.
func (c *cluster) wasSlow(n *node, recovery bool) bool {
	if n.m.Faulted("host.slow") {
		return true
	}
	if recovery || dstbugs.Bug("harness-c8-current-links") {
		return false
	}
	for m := range c.tenant {
		if slices.Contains(c.wasAt[n.name], m.Name()) && m.Faulted("host.slow") {
			return true
		}
	}
	return false
}
