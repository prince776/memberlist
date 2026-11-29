package memberlist

// The Serf-like agent around each node: harness, not system under test
// (DST.md D4). It models only what Serf and Consul document:
//
//   - retry-join: at boot, join the other nodes' addresses, retrying every
//     retry interval (Consul's retry_interval, 30s, scaled) until one
//     answers;
//   - reconnect: every ReconnectInterval (Serf's default 30s, drawn around
//     it and scaled), try to join one member that failed (not left), for
//     ReconnectTimeout (Serf's 24h: the whole run).
//
// It learns who failed from its own EventDelegate, as Serf does, telling
// left from failed by the node's state in this process's node map when
// NotifyLeave fires (white-box: Node.State doesn't say, see DST.md S1).

import (
	"fmt"
	"net"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dstbugs"
)

// agent is one process's agent state, written from memberlist's callbacks
// (under its node lock) and read by the agent's loops.
type agent struct {
	c       *cluster
	nd      *node
	boot    int
	ml      *Memberlist
	failed  map[string]string // failed members' names -> join address
	members map[string]bool   // who this process's events say is a member (C9)

	delegate *delegate

	eventAfterShutdown bool // N1: this process delivered an event after Shutdown

	drawn uint32 // the incarnation UpdateNode or Leave last took (selfRace hook; S2, S3)

	pushPulls int // incoming push-pull handlers running (C24)
	refusals  int // incoming push-pulls refused as too many (round 3)

	unbounded bool // N5: a TCP fallback of this process dialed with no timeout

	changes int // node map changes of this process so far (onChange)

	wanted, fallbacks map[string]int // C25: TCP fallbacks decided and tried, per target, this probe
	keyStage          int            // the key rollout's stage this process is at (dst_keys_test.go)
	refutations       int            // refutations so far (the refuted hook)
	updating          bool           // an UpdateNode of the workload's is in flight
}

// NotifyJoin, NotifyLeave and NotifyUpdate are its EventDelegate.
func (a *agent) NotifyJoin(n *Node) {
	delete(a.failed, n.Name)
	a.c.onEvent(a, NodeJoin, n)
}

func (a *agent) NotifyLeave(n *Node) {
	if a.ml != nil {
		s, ok := a.ml.nodeMap[n.Name]
		if ok && s.State == StateDead {
			a.failed[n.Name] = n.Address()
		}
		if os.Getenv("DST_TRACE_AGENT") != "" {
			a.c.h.Logf("agent: %s (boot %d) NotifyLeave %s: in map %v, state %v", a.nd.name, a.boot, n.Name, ok, ok && s.State == StateDead)
		}
	}
	a.c.onEvent(a, NodeLeave, n)
}

func (a *agent) NotifyUpdate(n *Node) { a.c.onEvent(a, NodeUpdate, n) }

// meta is the process's meta after its seq-th update: a foreign node's
// marked, a big state seed's padded to near MetaMaxSize.
func (a *agent) meta(seq int) []byte {
	m := fmt.Sprintf("%d:%d", a.boot, seq)
	if a.nd.foreign {
		m = foreignMeta + m
	}
	if a.c.k.bigState && !a.c.smallMeta {
		m += "/" + strings.Repeat("m", MetaMaxSize-12-len(m))
	}
	return []byte(m)
}

// agent runs a booted node's agent: retry-join, then reconnect. A
// foreign node also tries the members at each round: they refuse it.
func (c *cluster) agent(w *dst.World, a *agent) {
	retry := time.Duration(float64(30*time.Second) * c.k.scale)
	if c.k.joinStorm {
		retry = c.k.config(nil, "x", "10.0.0.1", 0).TCPTimeout / 2
	}
	others := c.addrs(a.nd)
	if dstbugs.Bug("late-silent-suspicion") && a.nd.i == 0 {
		// A planted bug for C19's second half, in the harness: just before
		// the recovery phase ends, the first node silently holds another
		// dead (no broadcast, no hook), too late for push-pull to correct.
		w.GoNamed("late-silent-suspicion", func() {
			w.Sleep(max(0, c.start.Add(c.runFor-50*time.Millisecond).Sub(c.h.World().Now())))
			if !c.current(a) {
				return
			}
			a.ml.nodeLock.Lock()
			for _, s := range a.ml.nodes {
				if s.Name != a.nd.name && s.State == StateAlive {
					s.State = StateSuspect
					break
				}
			}
			a.ml.nodeLock.Unlock()
		})
	}
	w.GoNamed("retry-join", func() {
		for (len(others) > 0 || a.nd.foreign) && !a.ml.hasShutdown() {
			joined := false
			if a.nd.foreign && c.k.aliveGate {
				// No MergeDelegate: the join across succeeds, and each
				// side's AliveDelegate keeps the other out (C26).
				if n, _ := a.ml.Join(c.memberAddrs()); n > 0 {
					c.h.Sometimes("a join across the alive gate succeeded")
				}
				joined = len(others) == 0
			} else if a.nd.foreign {
				joined = c.joinRefused(a)
				if len(others) == 0 && c.split() {
					joined = true // no cluster of its own to join
				}
			}
			if len(others) > 0 {
				if c.bootJoin(w, a, others) {
					joined = true
				}
			}
			if joined {
				c.h.Sometimes("node joined at boot")
				break
			}
			w.Sleep(retry)
		}
		if c.spec.agentOff {
			return
		}
		if c.k.rejoin > 0 && len(others) > 0 {
			w.GoNamed("rejoin", func() {
				for {
					w.Sleep(c.k.rejoin)
					if a.ml.hasShutdown() {
						return
					}
					if n, _ := a.ml.Join(others); n > 0 {
						c.h.Sometimes("a periodic rejoin reached a seed")
					}
				}
			})
		}
		for !a.ml.hasShutdown() {
			w.Sleep(c.k.reconnect)
			if a.ml.hasShutdown() {
				return
			}
			if c.k.joinSeeds > 0 && len(others) > 0 && !c.knowsASeed(a) && !dstbugs.Bug("harness-no-seed-rejoin") {
				// With join seeds, and no seed alive in its view: every
				// peer it knew left (and came back as new processes that
				// don't know it), so it and whoever is with it are cut off
				// (baseline v2's hunt seed 124: two such nodes). Serf would
				// stay so; rejoin the seeds, as dskit's rejoin does.
				if n, _ := a.ml.Join(others); n > 0 {
					c.h.Sometimes("a node alone rejoined the seeds")
				}
				continue
			}
			var names []string
			for name := range a.failed {
				names = append(names, name)
			}
			if len(names) == 0 {
				continue
			}
			slices.Sort(names)
			pick := []string{names[w.Rand().IntN(len(names))]} // Serf's: one failed member at random
			if c.k.pushPullOff {
				// With push-pull off the agent is the only repair, and one
				// random pick a round has no bound on reaching a given
				// member (TestDSTLarge seed 3: three failed, the falsely
				// dead one missed nine rounds running). Every failed member
				// each round, as dskit's rejoin does its seeds.
				pick = names
			}
			for _, name := range pick {
				if n, _ := a.ml.Join([]string{a.failed[name]}); n > 0 {
					c.h.Sometimes("agent reconnected a failed member")
				}
			}
		}
	})
}

// joinRefused is C16 (contract proposed by us, from #132; DST.md 17,
// A1): a foreign node joins the members, every one of which refuses it.
// A Join that returns nil had some contacted member accept the joiner,
// so here it must return 0 and an error. Upstream, the refusing member
// sends its state before asking its MergeDelegate, and the joiner counts
// it joined: counted in the default build, a failure with the candidate
// fix on. It reports whether the Join returned nil.
func (c *cluster) joinRefused(a *agent) bool {
	n, err := a.ml.Join(c.memberAddrs())
	if n == 0 && err != nil {
		c.h.Sometimes("C16: a refused join returned an error")
		return false
	}
	c.h.Sometimes("#132: a join refused by every member returned nil")
	if dstbugs.Fix("fix-merge-refusal") {
		c.failf(C16, "%s (boot %d): Join of the members, each of which refuses it, returned %d, %v", a.nd.name, a.boot, n, err)
	}
	return true
}

// joinAddr is a node's join address.
func joinAddr(ip string) string { return net.JoinHostPort(ip, fmt.Sprint(dstPort)) }

// knowsASeed reports whether a's process holds some join seed other than
// itself alive (or suspect).
func (c *cluster) knowsASeed(a *agent) bool {
	a.ml.nodeLock.RLock()
	defer a.ml.nodeLock.RUnlock()
	j := 0
	for _, o := range c.nodes {
		if o.foreign != a.nd.foreign {
			continue
		}
		if j++; j > c.k.joinSeeds {
			break
		}
		if o == a.nd {
			continue
		}
		if s, ok := a.ml.nodeMap[o.name]; ok && !s.DeadOrLeft() {
			return true
		}
	}
	return false
}

// bootJoin is a node's join at boot: one Join, or with a join flood
// (clusterSpec.joinFlood) that many at once, waiting for all of them.
// It reports whether any reached a node.
func (c *cluster) bootJoin(w *dst.World, a *agent, others []string) bool {
	if c.k.joinFlood == 0 {
		n, _ := a.ml.Join(others)
		return n > 0
	}
	done := dst.MakeChan[bool](w, c.k.joinFlood)
	for range c.k.joinFlood {
		w.GoNamed("join-flood", func() {
			n, _ := a.ml.Join(others)
			done.Send(n > 0)
		})
	}
	ok := false
	for range c.k.joinFlood {
		v, _ := done.Recv()
		ok = v || ok
	}
	return ok
}
