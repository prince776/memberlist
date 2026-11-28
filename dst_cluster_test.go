package memberlist

// The simulated cluster for deterministic simulation tests (go-dst-kit,
// DST.md): machines named by IP, a real memberlist on each, using the real
// NetTransport over the simulated network, its configuration drawn per
// seed; a Serf-like agent around each node (dst_agent_test.go); the model
// and the checks (dst_checks_test.go). The sweeps are in dst_test.go.

import (
	"bytes"
	"fmt"
	"log"
	"slices"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

const dstPort = 7946

// clusterSpec says what to simulate.
type clusterSpec struct {
	nodes    int    // machines, each running one node (0: drawn, 1 to 9)
	base     string // "local", "lan", "wan", or "" for drawn
	maxScale float64
	// agentOff leaves the Serf-like agent's reconnect loop out (retry-join
	// at boot stays): checks for short partitions must hold without it.
	agentOff bool
}

// knobs is the cluster's configuration for one seed: what an operator
// sets, each changing which code paths run (DST.md 4).
type knobs struct {
	base                    string
	scale                   float64 // every interval and timeout, times this
	suspicionMult           int
	suspicionMaxTimeoutMult int
	awarenessMax            int
	indirectChecks          int
	tcpPingsOff             bool
	retransmitMult          int
	gossipNodes             int
	protocol                []int // per node
	compression             bool
	encryption              bool
	label                   string
	handoffDepth            int
	udpBuffer               int
	namesAreIPs             bool // node names are their IPs (memberlist's CRC lookup by address works)
	reconnect               time.Duration
	// rtt99 is the seed's network's 99th-percentile round trip (latency
	// is a property of the network, not a fault): an operator sets
	// ProbeTimeout at least that, as memberlist's docs say, so config
	// raises it (and ProbeInterval, TCPTimeout with it) when the scaled
	// default is shorter. Slow links (gray failure) are not counted: they
	// are what the envelope is about.
	rtt99 time.Duration
}

func (k knobs) String() string {
	return fmt.Sprintf("rtt p99 %v, ", k.rtt99) + fmt.Sprintf("%s x%.2f, suspicion mult %d max x%d, awareness %d, indirect %d, tcp pings off %v, retransmit %d, gossip nodes %d, protocol %v, compression %v, encryption %v, label %q, handoff %d, udp buffer %d, names are IPs %v, reconnect %v",
		k.base, k.scale, k.suspicionMult, k.suspicionMaxTimeoutMult, k.awarenessMax, k.indirectChecks, k.tcpPingsOff, k.retransmitMult, k.gossipNodes,
		k.protocol, k.compression, k.encryption, k.label, k.handoffDepth, k.udpBuffer, k.namesAreIPs, k.reconnect)
}

// drawKnobs draws the configuration from its own stream, so the rest of
// the run's randomness doesn't move with it.
func drawKnobs(h *dsttest.Harness, spec clusterSpec, n int) knobs {
	r := h.World().Rand().Stream("memberlist config")
	pickI := func(xs ...int) int { return xs[r.IntN(len(xs))] }
	pickF := func(xs ...float64) float64 { return xs[r.IntN(len(xs))] }
	k := knobs{
		base:                    []string{"local", "local", "lan", "wan"}[r.IntN(4)],
		scale:                   pickF(1, 0.5, 0.2, 0.1),
		suspicionMult:           3 + r.IntN(4),
		suspicionMaxTimeoutMult: 1 + r.IntN(6),
		awarenessMax:            pickI(1, 2, 4, 8, 8),
		indirectChecks:          r.IntN(4),
		tcpPingsOff:             r.IntN(4) == 0,
		retransmitMult:          2 + r.IntN(3),
		gossipNodes:             2 + r.IntN(3),
		compression:             r.IntN(2) == 0,
		encryption:              r.IntN(3) == 0,
		handoffDepth:            pickI(1024, 1024, 8),
		udpBuffer:               pickI(1400, 1400, 512),
		namesAreIPs:             r.IntN(4) == 0,
	}
	if r.IntN(4) == 0 {
		k.label = "dst"
	}
	mixed := r.IntN(4) == 0
	p := 2 + r.IntN(4)
	for range n {
		if mixed {
			p = 2 + r.IntN(4)
		}
		k.protocol = append(k.protocol, p)
	}
	if spec.base != "" {
		k.base = spec.base
	}
	if spec.maxScale > 0 && k.scale > spec.maxScale {
		k.scale = spec.maxScale
	}
	sw := h.Swarm()
	k.rtt99 = 2 * (sw.MinLatency + time.Duration(4.6*float64(sw.MeanLatency)))
	// Serf's ReconnectInterval is 30s; drawn around it, scaled like the rest.
	k.reconnect = time.Duration(float64(time.Duration(15+r.IntN(31))*time.Second) * k.scale)
	return k
}

// config is node i's memberlist configuration.
func (k knobs) config(w *dst.World, name, ip string, i int) *Config {
	var c *Config
	switch k.base {
	case "lan":
		c = DefaultLANConfig()
	case "wan":
		c = DefaultWANConfig()
	default:
		c = DefaultLocalConfig()
	}
	s := func(d time.Duration) time.Duration { return time.Duration(float64(d) * k.scale) }
	c.TCPTimeout = s(c.TCPTimeout)
	c.PushPullInterval = s(c.PushPullInterval)
	c.ProbeInterval = s(c.ProbeInterval)
	c.ProbeTimeout = max(s(c.ProbeTimeout), 20*time.Millisecond, k.rtt99)
	c.ProbeInterval = max(c.ProbeInterval, 2*c.ProbeTimeout)
	c.TCPTimeout = max(c.TCPTimeout, 5*k.rtt99)
	c.GossipInterval = s(c.GossipInterval)
	c.GossipToTheDeadTime = s(c.GossipToTheDeadTime)
	c.SuspicionMult = k.suspicionMult
	c.SuspicionMaxTimeoutMult = k.suspicionMaxTimeoutMult
	c.AwarenessMaxMultiplier = k.awarenessMax
	c.IndirectChecks = k.indirectChecks
	c.DisableTcpPings = k.tcpPingsOff
	c.RetransmitMult = k.retransmitMult
	c.GossipNodes = k.gossipNodes
	c.ProtocolVersion = uint8(k.protocol[i])
	c.EnableCompression = k.compression
	if k.encryption {
		c.SecretKey = []byte("0123456789abcdef") // fixed: keys must not vary per process
	}
	c.Label = k.label
	c.HandoffQueueDepth = k.handoffDepth
	c.UDPBufferSize = k.udpBuffer
	c.Name = name
	c.BindAddr, c.AdvertiseAddr = ip, ip
	c.BindPort, c.AdvertisePort = dstPort, dstPort
	c.World = w
	c.Logger = log.New(logWriter{w}, name+" ", 0)
	c.DNSConfigPath = "/nonexistent" // never touched: joins use IPs
	return c
}

// logWriter sends memberlist's log to the World's event log (-dst.v).
type logWriter struct{ w *dst.World }

func (l logWriter) Write(p []byte) (int, error) {
	l.w.Logf("%s", bytes.TrimRight(p, "\n"))
	return len(p), nil
}

// node is one machine and the memberlist process on it now.
type node struct {
	name, ip string
	i        int
	m        *dsttest.Machine
	ml       *Memberlist // the current process's, set at boot (stale while down)
	agent    *agent      // the current process's agent
	boot     int         // process number, counting every start
	shut     bool        // the process left and shut down; a new one is coming
	started  time.Time   // when the current process started (true time)
}

// cluster is one seed's simulated cluster.
type cluster struct {
	h      *dsttest.Harness
	spec   clusterSpec
	k      knobs
	nodes  []*node
	byName map[string]*node

	convergedIn time.Duration // C5: how long after the faults stopped

	// The model, outside the machines (survives crashes).
	leftAt map[string]uint32 // the lowest incarnation at which some process of a node left (C4)

	last map[procKey]view // C1: what each process last held about each node

	leaves         map[string]map[uint32][]int // C10: each node's leaves: incarnation -> the processes that left at it
	allKnew        map[string]int              // C10: every running node held it left, while that process was the latest
	writes         map[string]write            // C11: every user write made, by value
	msgs           map[string]*sent            // C14: every message sent
	pendingUpdates map[*agent]time.Time        // C13: UpdateNode calls in progress

	declared   []declaration     // C8: every suspicion that timed out
	maxInc     map[string]uint32 // C10: the highest incarnation any process of a node held for itself
	c13Relaxed map[*agent]bool   // UpdateNode calls of dead processes counted
	start      time.Time         // the run's start (true time)
	runFor     time.Duration     // fault and recovery phases (C8's envelope)

	fUpdate, fWrites, fMessages, fLeave bool // workload features
}

func nodeIP(i int) string { return fmt.Sprintf("10.0.0.%d", i+1) }

// newCluster builds the machines; each boot runs a node and its agent.
func newCluster(h *dsttest.Harness, spec clusterSpec) *cluster {
	n := spec.nodes
	if n == 0 {
		n = 1 + h.World().Rand().Stream("memberlist size").IntN(9)
	}
	c := &cluster{h: h, spec: spec, k: drawKnobs(h, spec, n), byName: map[string]*node{}, leftAt: map[string]uint32{}, last: map[procKey]view{},
		leaves: map[string]map[uint32][]int{}, writes: map[string]write{}, msgs: map[string]*sent{}, pendingUpdates: map[*agent]time.Time{}, start: h.World().Now(), maxInc: map[string]uint32{}, c13Relaxed: map[*agent]bool{}}
	c.fUpdate, c.fWrites, c.fMessages, c.fLeave = h.Feature("meta updates"), h.Feature("user writes"), h.Feature("messages"), h.Feature("leaves")
	h.Logf("memberlist: %d nodes, %v", n, c.k)
	if probe := c.k.config(nil, "x", "10.0.0.1", 0); probe.ProbeTimeout == c.k.rtt99 {
		h.Sometimes("probe timeout raised to the network's p99 RTT")
	}
	for i := range n {
		nd := &node{ip: nodeIP(i), i: i}
		nd.name = fmt.Sprintf("node%d", i+1)
		if c.k.namesAreIPs {
			nd.name = nd.ip
		}
		c.nodes = append(c.nodes, nd)
		c.byName[nd.name] = nd
	}
	for _, nd := range c.nodes {
		nd.m = h.Machine(nd.ip, func(w *dst.World) { c.run(w, nd) })
	}
	return c
}

// addrs is every other node's join address.
func (c *cluster) addrs(except *node) []string {
	var out []string
	for _, o := range c.nodes {
		if o != except {
			out = append(out, joinAddr(o.ip))
		}
	}
	return out
}

// run is one boot of a node's process: memberlist and its agent.
func (c *cluster) run(w *dst.World, nd *node) {
	nd.boot++
	nd.ml, nd.shut, nd.started = nil, false, c.h.World().Now()
	c.h.Logf("memberlist: %s process %d starts", nd.name, nd.boot)
	a := &agent{c: c, nd: nd, boot: nd.boot, failed: map[string]string{}, members: map[string]bool{}}
	nd.agent = a
	conf := c.k.config(w, nd.name, nd.ip, nd.i)
	conf.Events = a
	d := newDelegate(a)
	conf.Delegate, conf.Ping = d, d
	conf.dstHooks = &dstHooks{
		changed: func(m *Memberlist, name string) { c.onChange(a, m, name) },
		declared: func(m *Memberlist, name string, inc uint32, conf, k int, elapsed, min, max time.Duration) {
			c.onDeclared(a, name, inc, conf, k, elapsed, min, max)
		},
		refuted: func(m *Memberlist, accused, inc uint32) {
			// C3: a refutation beats the accusation.
			c.h.Sometimes("a node refuted an accusation")
			if inc <= accused {
				c.h.Failf("C3: %s (boot %d) refuted an accusation at incarnation %d with %d", nd.name, a.boot, accused, inc)
			}
		},
	}
	ml, err := Create(conf)
	if err != nil {
		c.h.Failf("%s: create: %v", nd.name, err)
		return
	}
	a.ml, nd.ml = ml, ml
	c.agent(w, a)
	w.GoNamed("actions", func() { c.actions(w, a, d) })
}

// onEvent is C9 as events arrive: per process, Join and Leave alternate
// for each node, starting with Join, and Update only comes for a member.
func (c *cluster) onEvent(a *agent, t NodeEventType, n *Node) {
	if a.ml != nil && a.ml.hasShutdown() {
		c.h.Sometimes("N1: an event delivered after Shutdown")
		c.h.Sometimes(fmt.Sprintf("N1: %s after Shutdown", []string{"NotifyJoin", "NotifyLeave", "NotifyUpdate"}[t]))
		if !a.eventAfterShutdown {
			a.eventAfterShutdown = true
			c.h.Sometimes("N1: a Shutdown followed by at least one event")
		}
	}
	member := a.members[n.Name]
	switch {
	case t == NodeJoin && member:
		c.h.Failf("C9: %s (boot %d) got NotifyJoin for %s, already a member", a.nd.name, a.boot, n.Name)
	case t == NodeLeave && !member:
		c.h.Failf("C9: %s (boot %d) got NotifyLeave for %s, not a member", a.nd.name, a.boot, n.Name)
	case t == NodeUpdate && !member:
		c.h.Failf("C9: %s (boot %d) got NotifyUpdate for %s, not a member", a.nd.name, a.boot, n.Name)
	}
	switch t {
	case NodeJoin:
		a.members[n.Name] = true
	case NodeLeave:
		a.members[n.Name] = false
		c.h.Sometimes("a member left or failed")
	}
}

// running is the nodes whose process is up.
func (c *cluster) running() []*node {
	return slices.DeleteFunc(slices.Clone(c.nodes), func(n *node) bool { return n.m.Dead() || n.ml == nil || n.shut })
}

// leaver is the process of name whose leave a Left at incarnation inc
// comes from: the earliest that left at inc, else at the closest below it
// (conservatively early: a later process then counts as new); 0 if none.
func (c *cluster) leaver(name string, inc uint32) int {
	best, bestInc := 0, uint32(0)
	for i, boots := range c.leaves[name] {
		if i > inc || i < bestInc {
			continue
		}
		b := slices.Min(boots)
		if i > bestInc || best == 0 || b < best {
			best, bestInc = b, i
		}
	}
	return best
}
