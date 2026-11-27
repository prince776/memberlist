package memberlist

// The workload (DST.md 5): what Serf and Consul do with memberlist, from
// each node's agent during the fault phase, and the model of it outside
// the machines.
//
//   - UpdateNode with new metadata (Serf's SetTags), timeout as Serf's
//     BroadcastTimeout (5s, scaled), sometimes 0 (no timeout);
//   - user broadcasts piggybacked on gossip (Serf's events), each a write
//     to a last-writer-wins map (Lamport clock), the whole map also
//     exchanged by push-pull (Serf's anti-entropy of its own state);
//   - SendReliable and SendBestEffort to a random member;
//   - Leave, then Shutdown, then later a new process under the same name
//     (a graceful restart).
//
// The ping delegate's ack payload names the responder (C15).

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// lww is one key's value in the user state: newest (clock, origin) wins.
type lww struct {
	val    string
	clock  uint64
	origin string
}

func (a lww) newer(b lww) bool {
	return a.clock > b.clock || a.clock == b.clock && a.origin > b.origin
}

// delegate is one process's memberlist Delegate and PingDelegate.
type delegate struct {
	a     *agent
	meta  []byte
	q     *TransmitLimitedQueue
	state map[string]lww
	clock uint64
}

func newDelegate(a *agent) *delegate {
	d := &delegate{a: a, state: map[string]lww{}}
	a.delegate = d
	d.meta = []byte(fmt.Sprintf("%d:0", a.boot))
	d.q = &TransmitLimitedQueue{NumNodes: func() int {
		if a.ml == nil {
			return 1
		}
		return a.ml.NumMembers()
	}, RetransmitMult: 3}
	return d
}

// userBroadcast is one write, gossiped; a newer write of the key
// invalidates it (NamedBroadcast).
type userBroadcast struct {
	key string
	msg []byte
}

func (b *userBroadcast) Invalidates(o Broadcast) bool {
	nb, ok := o.(NamedBroadcast)
	return ok && nb.Name() == b.key
}
func (b *userBroadcast) Name() string    { return b.key }
func (b *userBroadcast) Message() []byte { return b.msg }
func (b *userBroadcast) Finished()       {}

func (d *delegate) NodeMeta(limit int) []byte { return d.meta }

func (d *delegate) GetBroadcasts(overhead, limit int) [][]byte {
	return d.q.GetBroadcasts(overhead, limit)
}

// encodeWrite is "W key val clock origin".
func encodeWrite(k string, v lww) string {
	return fmt.Sprintf("W %s %s %d %s", k, v.val, v.clock, v.origin)
}

func decodeWrite(s string) (string, lww, bool) {
	f := strings.Fields(s)
	if len(f) != 5 || f[0] != "W" {
		return "", lww{}, false
	}
	c, err := strconv.ParseUint(f[3], 10, 64)
	return f[1], lww{f[2], c, f[4]}, err == nil
}

// merge applies a write it received (gossip or push-pull).
func (d *delegate) merge(k string, v lww) {
	d.clock = max(d.clock, v.clock)
	c := d.a.c
	if w, ok := c.writes[v.val]; !ok || w.key != k || w.clock != v.clock || w.origin != v.origin {
		c.h.Failf("C11: %s (boot %d) received a write no one made: %s=%v", d.a.nd.name, d.a.boot, k, v)
		return
	}
	if old, ok := d.state[k]; !ok || v.newer(old) {
		d.state[k] = v
	}
}

func (d *delegate) NotifyMsg(b []byte) {
	s := string(b)
	switch {
	case strings.HasPrefix(s, "W "):
		if k, v, ok := decodeWrite(s); ok {
			d.merge(k, v)
			d.a.c.h.Sometimes("user write received by gossip")
		}
	case strings.HasPrefix(s, "M "):
		d.a.c.delivered(d.a, s)
	default:
		d.a.c.h.Failf("C14: %s (boot %d) received a message no one sent: %q", d.a.nd.name, d.a.boot, s)
	}
}

func (d *delegate) LocalState(join bool) []byte {
	keys := make([]string, 0, len(d.state))
	for k := range d.state {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(encodeWrite(k, d.state[k]))
		b.WriteByte('\n')
	}
	return []byte(b.String())
}

func (d *delegate) MergeRemoteState(buf []byte, join bool) {
	for _, line := range strings.Split(string(buf), "\n") {
		if line == "" {
			continue
		}
		k, v, ok := decodeWrite(line)
		if !ok {
			d.a.c.h.Failf("C11: %s (boot %d) got a garbled remote state line %q", d.a.nd.name, d.a.boot, line)
			return
		}
		if old, had := d.state[k]; !had || v.newer(old) {
			d.a.c.h.Sometimes("user write learned by push-pull")
		}
		d.merge(k, v)
	}
}

// AckPayload names the responder; NotifyPingComplete checks it (C15).
func (d *delegate) AckPayload() []byte { return []byte(d.a.nd.name) }

func (d *delegate) NotifyPingComplete(other *Node, rtt time.Duration, payload []byte) {
	c := d.a.c
	if string(payload) != other.Name {
		// S4 (DST.md 7): upstream accepts an ack meant for an earlier
		// process. Counted in the default build; with the candidate fix on
		// (dstbugs), a failure.
		c.h.Sometimes("S4: a probe completed by an ack from another node")
		if bug("fix-random-seq") {
			c.h.Failf("C15: %s (boot %d) completed a probe of %s with an ack from %s", d.a.nd.name, d.a.boot, other.Name, payload)
		}
	}
	if rtt < 0 {
		c.h.Failf("C15: %s (boot %d) measured a negative RTT to %s: %v", d.a.nd.name, d.a.boot, other.Name, rtt)
	}
	c.h.Sometimes("probe completed")
}

// write is one user write the model knows of (C11).
type write struct {
	key    string
	clock  uint64
	origin string
}

// sent is one message the model knows of (C14).
type sent struct {
	to, from string
	toBoot   int
	reliable bool
	ok       bool // the send returned nil
	at       time.Time
	got      int // deliveries
}

func (c *cluster) delivered(a *agent, s string) {
	f := strings.Fields(s)
	m, ok := c.msgs[s]
	if !ok || len(f) != 3 {
		c.h.Failf("C14: %s (boot %d) received a message no one sent: %q", a.nd.name, a.boot, s)
		return
	}
	if m.to != a.nd.name {
		c.h.Failf("C14: %s received %q, sent to %s", a.nd.name, s, m.to)
	}
	m.got++
	if m.reliable && m.got > 1 {
		c.h.Failf("C14: %s received the reliable message %q %d times", a.nd.name, s, m.got)
	}
	c.h.Sometimes("message delivered")
}

// actions is a process's workload during the fault phase: one action
// every while, as the features allow, until it leaves.
func (c *cluster) actions(w *dst.World, a *agent, d *delegate) {
	h := c.h
	timeout := time.Duration(float64(5*time.Second) * c.k.scale) // Serf's BroadcastTimeout
	seq := 0
	for h.Phase() < dsttest.Faulty && !a.ml.hasShutdown() {
		w.Sleep(10 * time.Millisecond)
	}
	for h.Phase() == dsttest.Faulty && !a.ml.hasShutdown() {
		w.Sleep(time.Duration(float64(time.Duration(200+w.Rand().IntN(2000))*time.Millisecond) * c.k.scale))
		if h.Phase() != dsttest.Faulty || a.ml.hasShutdown() {
			return
		}
		seq++
		switch r := w.Rand().IntN(100); {
		case r < 15 && c.fUpdate:
			c.updateNode(w, a, d, seq, timeout)
		case r < 50 && c.fWrites:
			key := fmt.Sprintf("k%d", w.Rand().IntN(5))
			d.clock++
			v := lww{val: fmt.Sprintf("%s.%d.%d", a.nd.name, a.boot, seq), clock: d.clock, origin: a.nd.name}
			c.writes[v.val] = write{key, v.clock, v.origin}
			d.state[key] = v
			d.q.QueueBroadcast(&userBroadcast{key: key, msg: []byte(encodeWrite(key, v))})
		case r < 80 && c.fMessages:
			c.send(w, a, seq)
		case r < 85 && c.fLeave:
			c.leaveAndComeBack(w, a, timeout)
			return
		}
	}
}

func (c *cluster) updateNode(w *dst.World, a *agent, d *delegate, seq int, timeout time.Duration) {
	if w.Rand().IntN(8) == 0 {
		timeout = 0 // no timeout: blocks until the broadcast is done
	}
	meta := []byte(fmt.Sprintf("%d:%d", a.boot, seq))
	d.meta = meta
	start := w.Now()
	c.pendingUpdates[a] = start
	err := a.ml.UpdateNode(timeout)
	delete(c.pendingUpdates, a)
	a.ml.nodeLock.RLock()
	got := slices.Clone(a.ml.nodeMap[a.nd.name].Meta)
	a.ml.nodeLock.RUnlock()
	if string(got) != string(meta) && !a.ml.hasLeft() {
		c.h.Failf("C13: %s (boot %d): UpdateNode returned %v, and the local node's meta is %q, not %q", a.nd.name, a.boot, err, got, meta)
	}
	if err == nil {
		c.h.Sometimes("UpdateNode succeeded")
	}
}

func (c *cluster) send(w *dst.World, a *agent, seq int) {
	members := slices.DeleteFunc(a.ml.Members(), func(n *Node) bool { return n.Name == a.nd.name })
	if len(members) == 0 {
		return
	}
	to := *members[w.Rand().IntN(len(members))]
	reliable := w.Rand().IntN(2) == 0
	msg := fmt.Sprintf("M %s.%d.%d %s", a.nd.name, a.boot, seq, to.Name)
	m := &sent{to: to.Name, toBoot: c.byName[to.Name].boot, from: a.nd.name, reliable: reliable, at: w.Now()}
	c.msgs[msg] = m
	var err error
	if reliable {
		err = a.ml.SendReliable(&to, []byte(msg))
	} else {
		err = a.ml.SendBestEffort(&to, []byte(msg))
	}
	m.ok = err == nil
}

// leaveAndComeBack leaves gracefully, shuts down, and later starts a new
// process under the same name (as a restarted agent would).
func (c *cluster) leaveAndComeBack(w *dst.World, a *agent, timeout time.Duration) {
	nd := a.nd
	a.ml.nodeLock.RLock()
	inc := a.ml.nodeMap[nd.name].Incarnation
	a.ml.nodeLock.RUnlock()
	if old, ok := c.leftAt[nd.name]; !ok || inc < old {
		c.leftAt[nd.name] = inc
	}
	// C10 holds only for a leave at or above every incarnation the name
	// reached: memberlist doesn't persist incarnations, so a new process
	// that leaves before it caught up with its predecessor's can be
	// overridden by the predecessor's alive (DST.md 7, N2).
	if inc >= c.maxInc[nd.name] {
		if c.leaves[nd.name] == nil {
			c.leaves[nd.name] = map[uint32][]int{}
		}
		c.leaves[nd.name][inc] = append(c.leaves[nd.name][inc], a.boot)
	} else {
		c.h.Sometimes("a process left below an earlier process's incarnation")
	}
	c.h.Logf("memberlist: %s process %d leaves at incarnation %d", nd.name, a.boot, inc)
	err := a.ml.Leave(timeout)
	c.h.Logf("memberlist: %s process %d left: %v", nd.name, a.boot, err)
	a.ml.nodeLock.RLock()
	self := *a.ml.nodeMap[nd.name]
	a.ml.nodeLock.RUnlock()
	if self.State != StateLeft {
		c.h.Failf("C12: %s (boot %d): Leave returned %v, and the node holds itself %s at incarnation %d, not left (it was at %d)", nd.name, a.boot, err, self.State.metricsString(), self.Incarnation, inc)
	}
	if err == nil {
		c.h.Sometimes("Leave succeeded")
	}
	nd.shut = true
	a.ml.Shutdown()
	c.h.Sometimes("node left and shut down")
	w.Sleep(time.Duration(float64(time.Duration(500+w.Rand().IntN(5000))*time.Millisecond) * c.k.scale))
	c.run(w, nd)
}
