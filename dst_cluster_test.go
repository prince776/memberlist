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
	"net"
	"slices"
	"strings"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dstbugs"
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
	// foreign adds one or two nodes of another datacenter (Consul's
	// segments): every member's MergeDelegate refuses a join whose peers
	// include one; theirs accept anything (#132; DST.md 17, A1).
	foreign bool
	// moving is the Kubernetes class (DST.md 17, A12): two spare
	// machines, and a node whose machine went down may come back on a
	// spare instead (a pod rescheduled: same name, new address), freeing
	// its machine to host another later (an address reused by another
	// name); DeadNodeReclaimTime is drawn, and a ConflictDelegate counts
	// conflicts.
	moving bool
	// joinFlood (round 3, #259's reach; with mass and large): each node's
	// join at boot runs as several Joins at once, so a mass restart's
	// joins put more than maxPushPullRequests incoming push-pulls on a
	// seed. It stands in for the hundreds of nodes that do it in real
	// clusters: what #259 needs is the target's load (DST.md 21).
	joinFlood bool
	// mass is the mass-restart class (#311; DST.md 17, A3): push-pull is
	// off (PushPullInterval 0) in a quarter of its seeds.
	mass bool
	// large draws 16 to 32 nodes rather than 1 to 9 (DST.md 20, A9; #311
	// and #259 need them): detection spreads out, dissemination leaves a
	// residue, push-pull scales.
	large bool
	// tcpOnly forces the TCP-only transport (knobs.tcpOnly).
	tcpOnly bool
	// keys forces a key rollout (knobs.keys).
	keys bool
}

// knobs is the cluster's configuration for one seed: what an operator
// sets, each changing which code paths run (DST.md 4).
type knobs struct {
	logMark                 func(self string, line []byte) // round 3: log templates as markers (dst_signals_test.go)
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
	// probeRatio, when not 0, sets ProbeInterval to ProbeTimeout times it
	// (0.5 to 1): configs with ProbeTimeout ≥ ProbeInterval, which nothing
	// forbids (#149; DST.md 17, A2), in a quarter of the seeds.
	probeRatio  float64
	pushPullOff bool // PushPullInterval 0 (clusterSpec.mass)
	// bigState, in a quarter of the seeds: meta near MetaMaxSize, and each
	// user write padded to 20KB, so push-pull carries ~100KB of user state
	// and no write fits a gossip datagram (DST.md 17, A10; dskit's KV and
	// Alertmanager's silences are such state). simnet has no bandwidth
	// limits: this exercises sizes and buffers, not transfer times.
	bigState bool
	reclaim  time.Duration // DeadNodeReclaimTime (clusterSpec.moving; else 0)
	// aliveGate, in half the foreign seeds: each datacenter's nodes have an
	// AliveDelegate refusing the other's nodes (by meta), and no
	// MergeDelegate, as memberlist's docs say a MergeDelegate alone
	// can't stop passive merging (DST.md 20, A13). Joins across succeed;
	// the alives never get in.
	aliveGate bool
	// rejoin, when not 0 (half the seeds), is a periodic rejoin of the
	// join seeds alongside Serf's reconnect, as dskit's rejoin interval
	// and Alertmanager's reconnect do (DST.md 20, A15): 5 to 20s, scaled.
	rejoin time.Duration
	// keys is the seed's key rollout (dst_keys_test.go): "rotate" (with
	// encryption on), "enable" (with it off), or "", in three quarters of
	// the seeds (DST.md 20, A8).
	keys string
	// tcpOnly, in a sixth of the seeds (or clusterSpec.tcpOnly), runs
	// every node on tcpTransport, packets as short TCP exchanges, with
	// dskit's 2s dial timeout scaled (DST.md 20, A11).
	tcpOnly bool
	// slowDelegate, in a quarter of the seeds, bounds a random delay in
	// each LocalState and MergeRemoteState call (up to a quarter of
	// TCPTimeout): delegates that do real work, as Alertmanager's and
	// dskit's do; the docs ask only NotifyMsg and GetBroadcasts not to
	// block (DST.md 17, A14).
	slowDelegate time.Duration
	// joinStorm, in a third of the mass seeds (R4, #259): retry-join every
	// half TCPTimeout rather than every 30s (dskit's join retries back off
	// from 1s), and a slow delegate of a quarter to a half of TCPTimeout,
	// so a mass restart's joins pile push-pull handlers up at the seeds.
	joinStorm bool
	// joinFlood is how many Joins a node's join at boot runs at once
	// (clusterSpec.joinFlood: 8 to 16; 0 for one).
	joinFlood int
	// joinSeeds, when not 0, is how many nodes (the first ones, Consul's
	// servers) every retry-join lists, rather than every node: as real
	// deployments do, so a restarted node meets only those at once
	// (clusterSpec.mass: 1 to 3).
	joinSeeds int
	// rtt99 is the seed's network's 99th-percentile round trip (latency
	// is a property of the network, not a fault): an operator sets
	// ProbeTimeout at least that, as memberlist's docs say, so config
	// raises it (and ProbeInterval, TCPTimeout with it) when the scaled
	// default is shorter. Slow links (gray failure) are not counted: they
	// are what the envelope is about.
	rtt99 time.Duration
}

func (k knobs) String() string {
	return fmt.Sprintf("rtt p99 %v, probe ratio %.2f, push-pull off %v, join seeds %d, big state %v, reclaim %v, slow delegate %v, alive gate %v, rejoin %v, tcp only %v, keys %q, join storm %v, ", k.rtt99, k.probeRatio, k.pushPullOff, k.joinSeeds, k.bigState, k.reclaim, k.slowDelegate, k.aliveGate, k.rejoin, k.tcpOnly, k.keys, k.joinStorm) + fmt.Sprintf("join flood %d, ", k.joinFlood) + fmt.Sprintf("%s x%.2f, suspicion mult %d max x%d, awareness %d, indirect %d, tcp pings off %v, retransmit %d, gossip nodes %d, protocol %v, compression %v, encryption %v, label %q, handoff %d, udp buffer %d, names are IPs %v, reconnect %v",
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
	if spec.large {
		// 32 nodes at a tenth of the default intervals probe every 10ms
		// each: 10 million steps in 44s simulated (round 2, A9). A fifth
		// keeps a large seed under a minute.
		k.scale = max(k.scale, 0.2)
	}
	k.rtt99 = 2 * (h.Settings().MinLatency + time.Duration(4.6*float64(h.Settings().MeanLatency)))
	// Serf's ReconnectInterval is 30s; drawn around it, scaled like the rest.
	k.reconnect = time.Duration(float64(time.Duration(15+r.IntN(31))*time.Second) * k.scale)
	if rp := h.World().Rand().Stream("memberlist probe ratio"); rp.IntN(4) == 0 && !spec.large {
		// Not with 16 to 32 nodes: probing every ProbeTimeout or faster
		// there costs 10M steps a seed (hunt seed 20); small clusters
		// cover #149's configs.
		k.probeRatio = 0.5 + 0.5*rp.Float64()
	}
	if spec.mass && h.World().Rand().Stream("memberlist push-pull off").IntN(4) == 0 {
		k.pushPullOff = true
	}
	if spec.mass {
		k.joinSeeds = 1 + h.World().Rand().Stream("memberlist join seeds").IntN(3)
	}
	k.bigState = h.World().Rand().Stream("memberlist big state").IntN(4) == 0
	if rs := h.World().Rand().Stream("memberlist slow delegate"); rs.IntN(4) == 0 {
		k.slowDelegate = time.Duration(rs.Float64() * float64(k.config(nil, "x", "10.0.0.1", 0).TCPTimeout) / 4)
	}
	if h.World().Rand().Stream("memberlist keys").IntN(4) == 0 || spec.keys {
		k.keys = "enable"
		if k.encryption {
			k.keys = "rotate"
		}
	}
	k.tcpOnly = spec.tcpOnly || h.World().Rand().Stream("memberlist tcp only").IntN(6) == 0
	if rj := h.World().Rand().Stream("memberlist rejoin"); rj.IntN(2) == 0 {
		k.rejoin = time.Duration(float64(time.Duration(5+rj.IntN(16))*time.Second) * k.scale)
	}
	if spec.foreign && h.World().Rand().Stream("memberlist alive gate").IntN(2) == 0 {
		k.aliveGate = true
	}
	if spec.joinFlood {
		k.joinFlood = 8 + h.World().Rand().Stream("memberlist join flood").IntN(9)
	}
	if spec.mass && (spec.joinFlood || h.World().Rand().Stream("memberlist join storm").IntN(3) == 0) {
		k.joinStorm = true
		tcp := k.config(nil, "x", "10.0.0.1", 0).TCPTimeout
		k.slowDelegate = max(k.slowDelegate, tcp/4+time.Duration(h.World().Rand().Stream("memberlist join storm").Float64()*float64(tcp/4)))
	}
	if spec.moving {
		k.namesAreIPs = false // a name outlives its address
		if rr := h.World().Rand().Stream("memberlist reclaim"); rr.IntN(2) == 0 {
			k.reclaim = time.Duration(float64(time.Duration(1+rr.IntN(10))*time.Second) * k.scale)
		}
	}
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
	if k.pushPullOff {
		c.PushPullInterval = 0
	}
	c.ProbeInterval = s(c.ProbeInterval)
	c.ProbeTimeout = max(s(c.ProbeTimeout), 20*time.Millisecond, k.rtt99)
	c.ProbeInterval = max(c.ProbeInterval, 2*c.ProbeTimeout)
	if k.probeRatio > 0 {
		c.ProbeInterval = time.Duration(float64(c.ProbeTimeout) * k.probeRatio)
	}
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
	c.DeadNodeReclaimTime = k.reclaim
	c.UDPBufferSize = k.udpBuffer
	c.Name = name
	c.BindAddr, c.AdvertiseAddr = ip, ip
	c.BindPort, c.AdvertisePort = dstPort, dstPort
	c.World = w
	c.Logger = log.New(logWriter{w: w, self: name, mark: k.logMark}, name+" ", 0)
	c.DNSConfigPath = "/nonexistent" // never touched: joins use IPs
	return c
}

// logWriter sends memberlist's log to the World's event log (-dst.v).
type logWriter struct {
	w    *dst.World
	self string
	mark func(self string, line []byte)
}

func (l logWriter) Write(p []byte) (int, error) {
	if l.mark != nil {
		l.mark(l.self, p)
	}
	l.w.Logf("%s", bytes.TrimRight(p, "\n"))
	return len(p), nil
}

// node is one machine and the memberlist process on it now.
type node struct {
	name, ip string
	i        int
	m        *dsttest.Machine
	foreign  bool        // of the other datacenter (clusterSpec.foreign)
	ml       *Memberlist // the current process's, set at boot (stale while down)
	agent    *agent      // the current process's agent
	boot     int         // process number, counting every start
	shut     bool        // the process left and shut down; a new one is coming
	started  time.Time   // when the current process started (true time)
}

// cluster is one seed's simulated cluster.
type cluster struct {
	viol     [nCheck]error // each check's first violation (failf)
	endDone  bool
	endWhich check // which end check fails (endCheck), nCheck for none
	endErr   error
	h        *dsttest.Harness
	spec     clusterSpec
	k        knobs
	nodes    []*node
	byName   map[string]*node

	convergedIn time.Duration // C5: how long after the faults stopped
	converged5  bool          // C5 held, strictly, in the recovery phase

	// C19: lost nodes every process had detected, and which processes
	// have held one of them not alive since.
	lostAt   map[string]time.Time
	gone     map[string]time.Time
	notAlive map[procKey]bool
	// notAliveEarly: likewise, before every process detected the loss.
	notAliveEarly map[procKey]bool
	// lostInc: the lost process's own incarnation when it was lost;
	// deadInc: the highest incarnation each process has held a node dead
	// or left at (kept after it forgets the node). A detection counts only
	// at lostInc or above (round 3's guided control, path 556/@102072).
	lostInc map[string]uint32
	deadInc map[procKey]uint32
	// ghosts: lost nodes a counted revival (#312's mechanism) brought back;
	// checkGhosts fails C19 if one outlasts a cycle (ghostsAt: last run).
	ghosts   map[string]bool
	ghostsAt time.Duration
	// mergedAt: when a process (observer, boot) last merged a push-pull's
	// state from a node (subject); changedAt: when a process's entry for
	// a node last changed. For N2's mask with push-pull on (C5).
	mergedAt  map[procKey]time.Time
	changedAt map[procKey]time.Time

	reaped map[procKey]bool           // C18: entries a process reaped (dead, then forgotten)
	tenant map[*dsttest.Machine]*node // moving: the node each machine hosts (nil: a spare)
	wasAt  map[string][]string        // moving: the addresses each node left

	// The model, outside the machines (survives crashes).
	leftAt map[string]uint32 // the lowest incarnation at which some process of a node left (C4)

	last map[procKey]view // C1: what each process last held about each node

	leaves         map[string]map[uint32][]int // C10: each node's leaves: incarnation -> the processes that left at it
	allKnew        map[string]int              // C10: every running node held it left, while that process was the latest
	writes         map[string]write            // C11: every user write made, by value
	msgs           map[string]*sent            // C14: every message sent
	pendingUpdates map[*agent]time.Time        // C13: UpdateNode calls in progress

	declared     []declaration     // C8: every suspicion that timed out
	maxInc       map[string]uint32 // C10: the highest incarnation any process of a node held for itself
	c13Relaxed   map[*agent]bool   // UpdateNode calls of dead processes counted
	start        time.Time         // the run's start (true time)
	runFor       time.Duration     // fault and recovery phases (C8's envelope)
	faultFor     time.Duration     // the fault phase (the key rollout fits in it)
	keyStage     int               // the key rollout's stage (dst_keys_test.go)
	keysDone     bool              // every running process at its last stage
	pushPullPeak int               // the most push-pull handlers one process has run at once (R4)
	refusalPeak  int               // the most push-pulls one process has refused (round 3, the join flood)
	smallMeta    bool              // N6's fix refused big state's meta at Create: every process's meta is small from then on
	ghostPushes  int               // N7: pushes by shut-down instances

	fUpdate, fWrites, fMessages, fLeave bool // workload features
}

func nodeIP(i int) string { return fmt.Sprintf("10.0.0.%d", i+1) }

// newCluster builds the machines; each boot runs a node and its agent.
func newCluster(h *dsttest.Harness, spec clusterSpec) *cluster {
	n := spec.nodes
	if n == 0 {
		n = 1 + h.World().Rand().Stream("memberlist size").IntN(9)
	}
	if spec.large {
		n = 16 + h.World().Rand().Stream("memberlist size large").IntN(17)
	}
	foreign := 0
	if spec.foreign {
		foreign = 1 + h.World().Rand().Stream("memberlist foreign").IntN(2)
	}
	c := &cluster{h: h, spec: spec, k: drawKnobs(h, spec, n+foreign), byName: map[string]*node{}, leftAt: map[string]uint32{}, last: map[procKey]view{},
		leaves: map[string]map[uint32][]int{}, writes: map[string]write{}, msgs: map[string]*sent{}, pendingUpdates: map[*agent]time.Time{}, start: h.World().Now(), maxInc: map[string]uint32{}, c13Relaxed: map[*agent]bool{},
		lostAt: map[string]time.Time{}, gone: map[string]time.Time{}, notAlive: map[procKey]bool{}, notAliveEarly: map[procKey]bool{}, lostInc: map[string]uint32{}, ghosts: map[string]bool{}, mergedAt: map[procKey]time.Time{}, changedAt: map[procKey]time.Time{}, deadInc: map[procKey]uint32{}, reaped: map[procKey]bool{}, tenant: map[*dsttest.Machine]*node{}, wasAt: map[string][]string{}}
	c.fUpdate, c.fWrites, c.fMessages, c.fLeave = h.Feature("meta updates"), h.Feature("user writes"), h.Feature("messages"), h.Feature("leaves")
	c.registerChecks(h)
	h.Progress("push-pull handlers at one node", func() int64 { return int64(c.pushPullPeak) })
	c.signals(h)
	if spec.joinFlood {
		// Round 3: the handler peak saturates at maxPushPullRequests (a
		// saturated quantity steers no more than a saturated state);
		// refusals at one process can go on climbing. Only in the join
		// flood, so other classes' explorations stay as they were.
		h.Progress("most push-pull refusals at one node", func() int64 { return int64(c.refusalPeak) })
	}
	h.Logf("memberlist: %d nodes (%d foreign), %v", n, foreign, c.k)
	h.Logf("memberlist: spec %+v", spec)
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
	for i := range foreign {
		nd := &node{ip: fmt.Sprintf("10.0.1.%d", i+1), i: n + i, foreign: true}
		nd.name = fmt.Sprintf("dc2-node%d", i+1)
		if c.k.namesAreIPs {
			nd.name = nd.ip
		}
		c.nodes = append(c.nodes, nd)
		c.byName[nd.name] = nd
	}
	if !spec.moving {
		for _, nd := range c.nodes {
			nd.m = h.Machine(nd.ip, func(w *dst.World) { c.run(w, nd) })
		}
		return c
	}
	// Moving: each machine runs its tenant, if any; two spares start idle.
	var ms []*dsttest.Machine
	for i := range len(c.nodes) + 2 {
		ip := nodeIP(i)
		if i >= len(c.nodes) {
			ip = fmt.Sprintf("10.0.2.%d", i-len(c.nodes)+1)
		}
		var m *dsttest.Machine
		m = h.Machine(ip, func(w *dst.World) {
			if nd := c.tenant[m]; nd != nil {
				c.run(w, nd)
			}
		})
		ms = append(ms, m)
	}
	for i, nd := range c.nodes {
		nd.m = ms[i]
		c.tenant[ms[i]] = nd
	}
	c.move(h, ms)
	return c
}

// move reschedules nodes, in the fault phase: a node whose machine went
// down comes back on a spare that is up, half the time, as a pod does.
func (c *cluster) move(h *dsttest.Harness, ms []*dsttest.Machine) {
	decided := map[*dsttest.Machine]int{} // downtimes already decided, per machine
	h.Go(func(w *dst.World) {
		for h.Phase() <= dsttest.Faulty {
			w.Sleep(20 * time.Millisecond)
			if h.Phase() != dsttest.Faulty {
				continue
			}
			for _, nd := range c.nodes {
				if !nd.m.Dead() || len(nd.m.Timeline().Of(dsttest.Down).Intervals()) == decided[nd.m] {
					continue
				}
				decided[nd.m] = len(nd.m.Timeline().Of(dsttest.Down).Intervals())
				if w.Rand().IntN(2) != 0 {
					continue
				}
				var spare *dsttest.Machine
				for _, m := range ms {
					if c.tenant[m] == nil && !m.Dead() {
						spare = m
						break
					}
				}
				if spare == nil {
					continue
				}
				old := nd.m
				c.wasAt[nd.name] = append(c.wasAt[nd.name], nd.ip)
				c.tenant[old], c.tenant[spare] = nil, nd
				nd.m, nd.ip = spare, spare.Name()
				h.Logf("memberlist: %s moves from %s to %s", nd.name, old.Name(), spare.Name())
				h.Sometimes("a node moved to another address")
				spare.Kill()
				spare.Restart()
			}
		}
	})
}

// addrs is the join address of every other node of except's datacenter,
// or only of its first joinSeeds nodes if set (Consul's agents list the
// servers).
func (c *cluster) addrs(except *node) []string {
	var out []string
	j := 0
	for _, o := range c.nodes {
		if o.foreign != except.foreign {
			continue
		}
		j++
		if c.k.joinSeeds > 0 && j > c.k.joinSeeds {
			break
		}
		if o != except {
			out = append(out, joinAddr(o.ip))
		}
	}
	return out
}

// memberAddrs is the join address of every member (not foreign) node.
func (c *cluster) memberAddrs() []string {
	var out []string
	for _, o := range c.nodes {
		if !o.foreign {
			out = append(out, joinAddr(o.ip))
		}
	}
	return out
}

// split reports whether the foreign nodes stay a cluster of their own:
// with #132's fix strict (DST.md 17, A1). Upstream, a refused joiner gets
// the cluster's state anyway and gossips its way in, so there is one.
// With an AliveDelegate in each (aliveGate), they stay apart upstream too.
func (c *cluster) split() bool {
	return c.spec.foreign && (dstbugs.Fix("fix-merge-refusal") || c.k.aliveGate)
}

// together reports whether a and b must converge into one cluster.
func (c *cluster) together(a, b *node) bool { return !c.split() || a.foreign == b.foreign }

// groups is the running nodes, by the cluster they must converge to.
func (c *cluster) groups() [][]*node {
	up := c.running()
	if !c.split() {
		return [][]*node{up}
	}
	var mem, frn []*node
	for _, n := range up {
		if n.foreign {
			frn = append(frn, n)
		} else {
			mem = append(mem, n)
		}
	}
	return [][]*node{mem, frn}
}

// refuser is a member's MergeDelegate: it refuses a join whose peers
// include a node of the other datacenter (by its meta), as Consul's does.
type refuser struct{ c *cluster }

func (r refuser) NotifyMerge(peers []*Node) error {
	for _, p := range peers {
		if strings.HasPrefix(string(p.Meta), foreignMeta) {
			r.c.h.Sometimes("a member refused a foreign join")
			return fmt.Errorf("%s is of another datacenter", p.Name)
		}
	}
	return nil
}

// gate is a node's AliveDelegate under aliveGate: it refuses an alive of
// the other datacenter (by meta).
type gate struct {
	c       *cluster
	foreign bool
}

func (g gate) NotifyAlive(p *Node) error {
	if strings.HasPrefix(string(p.Meta), foreignMeta) != g.foreign {
		g.c.h.Sometimes("an AliveDelegate refused a node of the other datacenter")
		return fmt.Errorf("%s is of another datacenter", p.Name)
	}
	return nil
}

// conflicts is the moving class's ConflictDelegate: it counts them.
type conflicts struct{ c *cluster }

func (k conflicts) NotifyConflict(existing, other *Node) {
	k.c.h.Sometimes("an address conflict")
}

// foreignMeta prefixes a foreign node's meta.
const foreignMeta = "dc2/"

// run is one boot of a node's process: memberlist and its agent.
func (c *cluster) run(w *dst.World, nd *node) {
	nd.boot++
	nd.ml, nd.shut, nd.started = nil, false, c.h.World().Now()
	c.h.Logf("memberlist: %s process %d starts", nd.name, nd.boot)
	a := &agent{c: c, nd: nd, boot: nd.boot, failed: map[string]string{}, members: map[string]bool{}, wanted: map[string]int{}, fallbacks: map[string]int{}}
	nd.agent = a
	conf := c.k.config(w, nd.name, nd.ip, nd.i)
	c.keyConfig(conf, c.keyStage)
	a.keyStage = c.keyStage
	conf.Events = a
	d := newDelegate(a)
	d.w = w
	conf.Delegate, conf.Ping = d, d
	if c.k.tcpOnly {
		t, err := newTCPTransport(w, nd.ip, dstPort, c.k.packetTimeout())
		if err != nil {
			c.h.Failf("%s: tcp transport: %v", nd.name, err)
			return
		}
		conf.Transport = t
	}
	if c.k.aliveGate {
		conf.Alive = gate{c, nd.foreign}
	} else if c.spec.foreign && !nd.foreign {
		conf.Merge = refuser{c}
	}
	if c.spec.moving {
		conf.Conflict = conflicts{c}
	}
	conf.dstHooks = &dstHooks{
		changed: func(m *Memberlist, name string) { c.onChange(a, m, name) },
		declared: func(m *Memberlist, name string, inc uint32, conf, k int, elapsed, min, max time.Duration) {
			c.onDeclared(a, name, inc, conf, k, elapsed, min, max)
		},
		fallback: func(m *Memberlist, target string, deadline time.Time) {
			a.fallbacks[target]++
			c.onFallback(a, m, target, deadline)
		},
		fallbackWanted: func(m *Memberlist, target string) { a.wanted[target]++ },
		pushedAfterShutdown: func(m *Memberlist) {
			// N7 (DST.md 20): a Join that Leave and Shutdown overtook goes
			// on through its addresses, pushing the shut-down instance's
			// state, stale by then (hunt seed 51: a lost node revived).
			// Counted upstream; C27 with the candidate fix.
			c.ghostPushes++
			c.h.Sometimes("N7: a shut-down instance pushed its state")
			if dstbugs.Fix("fix-join-in-flight") {
				c.failf(C27, "%s (boot %d) started a push-pull after Shutdown", nd.name, a.boot)
			}
		},
		fallbackDone: func(m *Memberlist, target string) {
			// C25 (round 2, R3): a probe that failed directly and
			// indirectly, having decided on a TCP fallback, tried it before
			// counting the failure.
			c.h.Sometimes("a probe failed after its TCP fallback")
			if a.fallbacks[target] < a.wanted[target] {
				c.failf(C25, "%s (boot %d) failed a probe of %s without trying its TCP fallback (%d tried, %d decided)", nd.name, a.boot, target, a.fallbacks[target], a.wanted[target])
			}
			a.fallbacks[target], a.wanted[target] = 0, 0
		},
		merged: func(m *Memberlist, peer string) {
			// N2's mask with push-pull on (round 3): when this process last
			// merged a push-pull's state from each peer.
			host, _, _ := net.SplitHostPort(peer)
			for _, o := range c.nodes {
				if o.ip == host {
					c.mergedAt[procKey{nd.name, a.boot, o.name}] = c.h.World().Now()
				}
			}
		},
		pushPull: func(m *Memberlist, delta int, refused bool) {
			a.pushPulls += delta
			if a.pushPulls > c.pushPullPeak {
				// R4 (#259): how near a node comes to maxPushPullRequests.
				c.pushPullPeak = a.pushPulls
				for _, lvl := range []int{16, 32, 64, maxPushPullRequests} {
					if a.pushPulls == lvl {
						c.h.Sometimes(fmt.Sprintf("push-pull handlers at one node reached %d", lvl))
					}
				}
			}
			if !refused {
				return
			}
			// C24 (DST.md 17, A14): an incoming push-pull is refused only
			// when maxPushPullRequests handlers already run.
			c.h.Sometimes("a push-pull refused as too many")
			a.refusals++
			c.refusalPeak = max(c.refusalPeak, a.refusals)
			if a.pushPulls < maxPushPullRequests {
				c.failf(C24, "%s (boot %d) refused a push-pull as too many, with %d handlers running", nd.name, a.boot, a.pushPulls)
			}
		},
		selfRace: func(m *Memberlist, op string) {
			if op == "update" {
				a.drawn = m.incarnation.Load()
			} else {
				m.nodeLock.RLock()
				a.drawn = m.nodeMap[m.config.Name].Incarnation
				m.nodeLock.RUnlock()
			}
		},
		refuted: func(m *Memberlist, accused, inc uint32) {
			// C3: a refutation beats the accusation.
			c.h.Sometimes("a node refuted an accusation")
			a.refutations++
			if inc <= accused {
				c.failf(C3, "%s (boot %d) refuted an accusation at incarnation %d with %d", nd.name, a.boot, accused, inc)
			}
		},
	}
	ml, err := Create(conf)
	if err != nil && c.k.bigState && dstbugs.Fix("fix-meta-fits-packet") && strings.Contains(err.Error(), "a gossip packet holds") {
		// N6's fix on the creation path: Create refuses a meta whose alive
		// no gossip packet holds. Expected; the seed's nodes go on with
		// small meta (round 3).
		c.h.Logf("memberlist: %s: Create refused its meta (N6's fix): %v", nd.name, err)
		c.h.Sometimes("N6: Create refused a meta no gossip packet holds (the fix)")
		c.smallMeta = true
		a.delegate.meta = a.meta(0)
		if c.k.tcpOnly {
			// The refused Create shut its transport down: a new one
			// (join-flood seed 161: the retry reused the closed one).
			t, terr := newTCPTransport(w, nd.ip, dstPort, c.k.packetTimeout())
			if terr != nil {
				c.h.Failf("%s: tcp transport: %v", nd.name, terr)
				return
			}
			conf.Transport = t
		}
		ml, err = Create(conf)
	}
	if err != nil {
		c.h.Failf("%s: create: %v", nd.name, err)
		return
	}
	a.ml, nd.ml = ml, ml
	c.applyKeys(w, a)
	c.agent(w, a)
	w.GoNamed("actions", func() { c.actions(w, a, d) })
	if c.fUpdate {
		w.GoNamed("retag", func() { c.retag(w, a, d) })
	}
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
	c.checkNodeState(a, "the "+[]string{"NotifyJoin", "NotifyLeave", "NotifyUpdate"}[t]+" Node", n)
	member := a.members[n.Name]
	switch {
	case t == NodeJoin && member:
		c.failf(C9, "%s (boot %d) got NotifyJoin for %s, already a member", a.nd.name, a.boot, n.Name)
	case t == NodeLeave && !member:
		c.failf(C9, "%s (boot %d) got NotifyLeave for %s, not a member", a.nd.name, a.boot, n.Name)
	case t == NodeUpdate && !member:
		c.failf(C9, "%s (boot %d) got NotifyUpdate for %s, not a member", a.nd.name, a.boot, n.Name)
	}
	switch t {
	case NodeJoin:
		a.members[n.Name] = true
	case NodeLeave:
		a.members[n.Name] = false
		c.h.Sometimes("a member left or failed")
	}
}

// onFallback is C17 (contract proposed by us, from #149's proposal; DST.md
// 17, A2): a probe's TCP fallback ping gets ProbeInterval from its own
// start. memberlist's docs give no contract for it; upstream's deadline is
// the probe's start plus ProbeInterval, so the fallback starts with
// ProbeInterval − ProbeTimeout left, none when ProbeTimeout ≥
// ProbeInterval. Counted in the default build, a failure with the
// candidate fix on.
func (c *cluster) onFallback(a *agent, m *Memberlist, target string, deadline time.Time) {
	left, pi := deadline.Sub(m.world().Now()), m.config.ProbeInterval
	c.h.Sometimes("a TCP fallback ping started")
	if left >= pi {
		return
	}
	c.h.Sometimes("#149: a TCP fallback started with less than ProbeInterval left")
	if left <= 0 {
		c.h.Sometimes("#149: a TCP fallback started past its deadline")
	}
	if left == 0 {
		// N5 (DST.md 18): the dial's timeout is Until(deadline), and a zero
		// timeout means none, so this fallback dials with no timeout and
		// the probe loop waits on it (a silent host: until TCP gives up).
		// On virtual time the deadline is met exactly whenever the direct
		// wait ends at the ack handler's expiry (ProbeTimeout ≥ the scaled
		// ProbeInterval); a real clock rarely reads the same instant twice.
		c.h.Sometimes("N5: a TCP fallback dialed with no timeout")
		a.unbounded = true
	}
	if dstbugs.Fix("fix-fallback-deadline") {
		c.failf(C17, "%s (boot %d): the TCP fallback ping of %s started with %v left, under ProbeInterval %v", a.nd.name, a.boot, target, left, pi)
	}
}

// checkNodeState is C21: a Node memberlist hands out (an event's, or one
// of Members()) says the state the node map holds. Upstream's never does
// for a node that isn't alive (S1); counted in the default build, a
// failure with the candidate fix on.
func (c *cluster) checkNodeState(a *agent, what string, n *Node) {
	if a.ml == nil {
		return
	}
	s, ok := a.ml.nodeMap[n.Name]
	if !ok || n.State == s.State {
		return
	}
	c.h.Sometimes("S1: a Node handed out with another state than the node map's")
	if dstbugs.Fix("fix-node-state") {
		c.failf(C21, "%s (boot %d): %s for %s says %s, the node map %s", a.nd.name, a.boot, what, n.Name, n.State.metricsString(), s.State.metricsString())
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

// packetTimeout is tcpTransport's dial and write timeout: dskit's 2s
// default, scaled, and at least five p99 round trips.
func (k knobs) packetTimeout() time.Duration {
	return max(time.Duration(float64(2*time.Second)*k.scale), 5*k.rtt99)
}

// begin sets the run's phases from o and starts what is timed by them
// (the key rollout).
func (c *cluster) begin(o dsttest.Options) {
	c.runFor, c.faultFor = o.FaultPhase+o.RecoveryPhase, o.FaultPhase
	c.startKeys(c.h)
}
