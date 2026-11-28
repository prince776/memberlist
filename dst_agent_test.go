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
	"slices"
	"time"

	"github.com/prince776/go-dst-kit/dst"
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
}

// NotifyJoin, NotifyLeave and NotifyUpdate are its EventDelegate.
func (a *agent) NotifyJoin(n *Node) {
	delete(a.failed, n.Name)
	a.c.onEvent(a, NodeJoin, n)
}

func (a *agent) NotifyLeave(n *Node) {
	if a.ml != nil {
		if s, ok := a.ml.nodeMap[n.Name]; ok && s.State == StateDead {
			a.failed[n.Name] = n.Address()
		}
	}
	a.c.onEvent(a, NodeLeave, n)
}

func (a *agent) NotifyUpdate(n *Node) { a.c.onEvent(a, NodeUpdate, n) }

// agent runs a booted node's agent: retry-join, then reconnect.
func (c *cluster) agent(w *dst.World, a *agent) {
	retry := time.Duration(float64(30*time.Second) * c.k.scale)
	others := c.addrs(a.nd)
	w.GoNamed("retry-join", func() {
		for len(others) > 0 && !a.ml.hasShutdown() {
			if n, _ := a.ml.Join(others); n > 0 {
				c.h.Sometimes("node joined at boot")
				break
			}
			w.Sleep(retry)
		}
		if c.spec.agentOff {
			return
		}
		for !a.ml.hasShutdown() {
			w.Sleep(c.k.reconnect)
			if a.ml.hasShutdown() {
				return
			}
			var names []string
			for name := range a.failed {
				names = append(names, name)
			}
			if len(names) == 0 {
				continue
			}
			slices.Sort(names)
			name := names[w.Rand().IntN(len(names))]
			if n, _ := a.ml.Join([]string{a.failed[name]}); n > 0 {
				c.h.Sometimes("agent reconnected a failed member")
			}
		}
	})
}

// joinAddr is a node's join address.
func joinAddr(ip string) string { return net.JoinHostPort(ip, fmt.Sprint(dstPort)) }
