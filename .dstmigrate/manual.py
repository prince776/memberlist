# Hand edits after dstmigrate: where the tool can't know the World, and
# the API choices it can't make (the public Transport interface keeps its
# native channels; WorldTransport is the optional World-aware extension).
import re, sys

def edit(path, *pairs):
    s = open(path).read()
    for old, new in pairs:
        if old not in s:
            sys.exit(f"manual.py: {path}: not found:\n{old}")
        s = s.replace(old, new)
    open(path, 'w').write(s)

def imports(path, *paths):
    s = open(path).read()
    for p in paths:
        if '"%s"' % p not in s:
            s = s.replace('import (\n', 'import (\n\t"%s"\n' % p, 1)
    open(path, 'w').write(s)

# ---- config.go: the World memberlist runs in ----
edit('config.go', ('''type Config struct {
	// The name of this node. This must be unique in the cluster.
	Name string
''', '''type Config struct {
	// The name of this node. This must be unique in the cluster.
	Name string

	// World is the go-dst-kit World memberlist runs in: its goroutines,
	// timers, clock, locks, randomness and, through the default
	// NetTransport, its network. Nil is the real World (production).
	// A simulated World runs a whole cluster deterministically in tests.
	World *dst.World
'''))
imports('config.go', 'github.com/prince776/go-dst-kit/dst')

# ---- util.go: theRealWorld; random helpers take the World ----
edit('util.go',
    ('func randomOffset(n int) int {', 'func randomOffset(w *dst.World, n int) int {'),
    ('return __w.Rand().IntN(n)', 'return w.Rand().IntN(n)'),
    ('func shuffleNodes(nodes []*nodeState) {', 'func shuffleNodes(w *dst.World, nodes []*nodeState) {'),
    ('__w.Rand().Shuffle(len(nodes)', 'w.Rand().Shuffle(len(nodes)'),
    ('func moveDeadNodes(nodes []*nodeState, gossipToTheDeadTime time.Duration) int {',
     'func moveDeadNodes(w *dst.World, nodes []*nodeState, gossipToTheDeadTime time.Duration) int {'),
    ('if __w.Since(nodes[i].StateChange)', 'if w.Since(nodes[i].StateChange)'),
    ('func kRandomNodes(k int, nodes []*nodeState,', 'func kRandomNodes(w *dst.World, k int, nodes []*nodeState,'),
    ('\t\tshuffleNodes(nodes)\n', '\t\tshuffleNodes(w, nodes)\n'),
    ('idx := randomOffset(n)', 'idx := randomOffset(w, n)'),
)
s = open('util.go').read()
s += '''
// theRealWorld is the real World, for code with no World of its own (a
// Config without one, a transport made on its own, the tests).
var theRealWorld = sync.OnceValue(func() *dst.World { return realworld.New(realworld.Options{}) })
'''
open('util.go', 'w').write(s)
imports('util.go', 'sync', 'github.com/prince776/go-dst-kit/dst', 'github.com/prince776/go-dst-kit/realworld')

# ---- state.go and memberlist.go: pass m.w ----
edit('state.go',
    ('kRandomNodes(m.config.IndirectChecks,', 'kRandomNodes(m.world(), m.config.IndirectChecks,'),
    ('kRandomNodes(m.config.GossipNodes,', 'kRandomNodes(m.world(), m.config.GossipNodes,'),
    ('kRandomNodes(1, m.nodes,', 'kRandomNodes(m.world(), 1, m.nodes,'),
    ('moveDeadNodes(m.nodes,', 'moveDeadNodes(m.world(), m.nodes,'),
    ('\tshuffleNodes(m.nodes)\n', '\tshuffleNodes(m.world(), m.nodes)\n'),
    ('offset := randomOffset(n)', 'offset := randomOffset(m.world(), n)'),
    ('newSuspicion(s.From, k,', 'newSuspicion(m.world(), s.From, k,'),
)

# ---- suspicion.go: the timer's World ----
edit('suspicion.go',
    ('''type suspicion struct {
''', '''type suspicion struct {
	w *dst.World

'''),
    ('func newSuspicion(from string,', 'func newSuspicion(w *dst.World, from string,'),
    ('''	s := &suspicion{
''', '''	s := &suspicion{
		w:             w,
'''),
    ('s.timer = __w.AfterFunc(', 's.timer = w.AfterFunc('),
    ('s.start = __w.Now()', 's.start = w.Now()'),
)

# ---- broadcast.go: Finished's non-blocking notify needs no World ----
s = open('broadcast.go').read()
i = s.index('func (b *memberlistBroadcast) Finished() {')
j = s.index('\n}\n', i) + 3
s = s[:i] + '''func (b *memberlistBroadcast) Finished() {
	b.notify.TrySend(struct{}{})
}
''' + s[j:]
open('broadcast.go', 'w').write(s)

# ---- security.go: nonces from the World's random stream ----
edit('security.go',
    ('func encryptPayload(vsn encryptionVersion, key []byte, msg []byte, data []byte, dst *bytes.Buffer) error {',
     '''func encryptPayload(vsn encryptionVersion, key []byte, msg []byte, data []byte, dst *bytes.Buffer) error {
	return encryptPayloadRand(cryptoRand, vsn, key, msg, data, dst)
}

// cryptoRand is crypto/rand.Reader: the real World's.
var cryptoRand = dstpkg.CryptoReader(theRealWorld())

// encryptPayloadRand is encryptPayload with the nonce drawn from rnd (a
// World's dst.CryptoReader, so a simulation replays).
func encryptPayloadRand(rnd io.Reader, vsn encryptionVersion, key []byte, msg []byte, data []byte, dst *bytes.Buffer) error {'''),
    ('io.CopyN(dst, dst.CryptoReader(__w), nonceSize)', 'io.CopyN(dst, rnd, nonceSize)'),
    # The parameter named dst hides the package: import it as dstpkg.
    ('import (\n', 'import (\n\tdstpkg "github.com/prince776/go-dst-kit/dst"\n'),
)
edit('net.go',
    ('err := encryptPayload(m.encryptionVersion(), primaryKey,', 'err := encryptPayloadRand(dst.CryptoReader(m.world()), m.encryptionVersion(), primaryKey,'),
    ('err := encryptPayload(encVsn, key,', 'err := encryptPayloadRand(dst.CryptoReader(m.world()), encVsn, key,'),
)

# ---- transport.go: the public interface keeps native channels ----
edit('transport.go',
    ('PacketCh() dst.Chan[*Packet]', 'PacketCh() <-chan *Packet'),
    ('StreamCh() dst.Chan[net.Conn]', 'StreamCh() <-chan net.Conn'),
    ('''type Address struct {''', '''// WorldTransport is an optional extension of Transport for one whose
// channels are a go-dst-kit World's: memberlist then receives through them,
// which works in a simulated World too. A Transport without it is read
// through its native PacketCh and StreamCh, which only a real World can
// wait on. NetTransport and MockTransport implement it.
type WorldTransport interface {
	// PacketChan is PacketCh as a World channel.
	PacketChan() dst.Chan[*Packet]
	// StreamChan is StreamCh as a World channel.
	StreamChan() dst.Chan[net.Conn]
}

// transportChans returns the channels memberlist receives from t on.
func transportChans(t Transport) (dst.Chan[*Packet], dst.Chan[net.Conn]) {
	if wt, ok := t.(WorldTransport); ok {
		return wt.PacketChan(), wt.StreamChan()
	}
	return dst.RecvOnly(t.PacketCh()), dst.RecvOnly(t.StreamCh())
}

type Address struct {'''),
)

# ---- memberlist.go: the World, and the transport's channels ----
edit('memberlist.go',
    ('''	transport NodeAwareTransport
''', '''	transport NodeAwareTransport
	packetCh  dst.Chan[*Packet]  // the transport's, as World channels
	streamCh  dst.Chan[net.Conn] // (see WorldTransport)

	w *dst.World // the World memberlist runs in (Config.World)
'''),
    ('''func newMemberlist(conf *Config) (*Memberlist, error) {
''', '''func newMemberlist(conf *Config) (*Memberlist, error) {
	w := conf.World
	if w == nil {
		w = theRealWorld()
	}
'''),
    ('''			Logger:       logger,
			MetricLabels: conf.MetricLabels,
		}
''', '''			Logger:       logger,
			MetricLabels: conf.MetricLabels,
			World:        w,
		}
'''),
    ('''	m := &Memberlist{
		config:               conf,
''', '''	packetCh, streamCh := transportChans(transport)
	m := &Memberlist{
		w:                    w,
		packetCh:             packetCh,
		streamCh:             streamCh,
		config:               conf,
'''),
    ('dst.MakeChan[struct{}](__w, 0),\n\t\tleaveBroadcast:       dst.MakeChan[struct{}](__w, 1),',
     'dst.MakeChan[struct{}](w, 0),\n\t\tleaveBroadcast:       dst.MakeChan[struct{}](w, 1),'),
    ('handoffCh:            dst.MakeChan[struct{}](__w, 1),', 'handoffCh:            dst.MakeChan[struct{}](w, 1),'),
    ('''	__w.Go(func() { m.streamListen() })
	__w.Go(func() { m.packetListen() })
	__w.Go(func() { m.packetHandler() })
	__w.Go(func() { m.checkBroadcastQueueDepth() })''', '''	w.Go(func() { m.streamListen() })
	w.Go(func() { m.packetListen() })
	w.Go(func() { m.packetHandler() })
	w.Go(func() { m.checkBroadcastQueueDepth() })'''),
)
s = open('memberlist.go').read()
s += '''
// world is the World memberlist runs in: Config.World, else the real one
// (also for a Memberlist made as a literal, as some tests do).
func (m *Memberlist) world() *dst.World {
	if m.w != nil {
		return m.w
	}
	return theRealWorld()
}
'''
open('memberlist.go', 'w').write(s)
edit('net.go',
    ('dst.OnRecv(m.transport.StreamCh(),', 'dst.OnRecv(m.streamCh,'),
    ('dst.OnRecv(m.transport.PacketCh(),', 'dst.OnRecv(m.packetCh,'),
)

# ---- net_transport.go: listeners and dials on the World's network ----
edit('net_transport.go',
    ('''	// MetricLabels is a map of optional labels to apply to all metrics
	// emitted by this transport.
	MetricLabels []metrics.Label
}
''', '''	// MetricLabels is a map of optional labels to apply to all metrics
	// emitted by this transport.
	MetricLabels []metrics.Label

	// World is the go-dst-kit World whose network, goroutines and clock
	// the transport uses (nil: the real World).
	World *dst.World
}
'''),
    ('''	tcpListeners []*net.TCPListener
	udpListeners []*net.UDPConn
''', '''	tcpListeners []net.Listener
	udpListeners []net.PacketConn
	w            *dst.World
'''),
    ('''	// Build out the new transport.
	var ok bool
	t := NetTransport{
		config:       config,
		packetCh:     dst.MakeChan[*Packet](__w, 0),
		streamCh:     dst.MakeChan[net.Conn](__w, 0),
''', '''	// Build out the new transport.
	w := config.World
	if w == nil {
		w = theRealWorld()
	}
	var ok bool
	t := NetTransport{
		w:            w,
		config:       config,
		packetCh:     dst.MakeChan[*Packet](w, 0),
		streamCh:     dst.MakeChan[net.Conn](w, 0),
'''),
    ('tcpLn, err := net.ListenTCP("tcp", tcpAddr)', 'tcpLn, err := w.Net().Listen("tcp", tcpAddr.String())'),
    ('udpLn, err := net.ListenUDP("udp", udpAddr)', 'udpLn, err := w.Net().ListenPacket("udp", udpAddr.String())'),
    ('''		if err := setUDPRecvBuf(udpLn); err != nil {
			return nil, fmt.Errorf("failed to resize UDP buffer: %v", err)
		}''', '''		if uc, isUDP := udpLn.(*net.UDPConn); isUDP {
			if err := setUDPRecvBuf(uc); err != nil {
				return nil, fmt.Errorf("failed to resize UDP buffer: %v", err)
			}
		}'''),
    ('__w.Go(func() { goArg1(goArg2) })', 'w.Go(func() { goArg1(goArg2) })'),
    ('__w.Go(func() { goArg3(goArg4) })', 'w.Go(func() { goArg3(goArg4) })'),
    ('''func (t *NetTransport) PacketCh() dst.Chan[*Packet] {
	return t.packetCh
}''', '''func (t *NetTransport) PacketCh() <-chan *Packet {
	return t.packetCh.Raw()
}

// See WorldTransport.
func (t *NetTransport) PacketChan() dst.Chan[*Packet] {
	return t.packetCh
}'''),
    ('''func (t *NetTransport) StreamCh() dst.Chan[net.Conn] {
	return t.streamCh
}''', '''func (t *NetTransport) StreamCh() <-chan net.Conn {
	return t.streamCh.Raw()
}

// See WorldTransport.
func (t *NetTransport) StreamChan() dst.Chan[net.Conn] {
	return t.streamCh
}'''),
    ('''	dialer := net.Dialer{Timeout: timeout}
	return dialer.Dial("tcp", addr)''', '''	// As net.Dialer: a zero timeout is none.
	ctx := context.Background()
	if timeout != 0 {
		var cancel context.CancelFunc
		ctx, cancel = dst.WithTimeout(t.world(), ctx, timeout)
		defer cancel()
	}
	return t.world().Net().DialContext(ctx, "tcp", addr)'''),
    ('func (t *NetTransport) tcpListen(tcpLn *net.TCPListener) {', 'func (t *NetTransport) tcpListen(tcpLn net.Listener) {'),
    ('conn, err := tcpLn.AcceptTCP()', 'conn, err := tcpLn.Accept()'),
    ('func (t *NetTransport) udpListen(udpLn *net.UDPConn) {', 'func (t *NetTransport) udpListen(udpLn net.PacketConn) {'),
)
s = open('net_transport.go').read()
s += '''
// world is the transport's World: NetTransportConfig.World, else the real
// one (also for a NetTransport made as a literal, as a test does).
func (t *NetTransport) world() *dst.World {
	if t.w != nil {
		return t.w
	}
	return theRealWorld()
}
'''
open('net_transport.go', 'w').write(s)
imports('net_transport.go', 'context')

# ---- mock_transport.go: MockNetwork's World, and WorldTransport ----
s = open('mock_transport.go').read()
s = re.sub(r'\bt\.net\.w\b', 't.net.world()', s)
s = re.sub(r'\bn\.w\b', 'n.world()', s)
open('mock_transport.go', 'w').write(s)
edit('mock_transport.go',
    ('''func (t *MockTransport) PacketCh() dst.Chan[*Packet] {
	return t.packetCh
}''', '''func (t *MockTransport) PacketCh() <-chan *Packet {
	return t.packetCh.Raw()
}

// See WorldTransport.
func (t *MockTransport) PacketChan() dst.Chan[*Packet] {
	return t.packetCh
}'''),
    ('''func (t *MockTransport) StreamCh() dst.Chan[net.Conn] {
	return t.streamCh
}''', '''func (t *MockTransport) StreamCh() <-chan net.Conn {
	return t.streamCh.Raw()
}

// See WorldTransport.
func (t *MockTransport) StreamChan() dst.Chan[net.Conn] {
	return t.streamCh
}'''),
)
s = open('mock_transport.go').read()
s = s.replace('''type MockNetwork struct {
''', '''type MockNetwork struct {
	// World is the World its transports' channels and clocks belong to
	// (nil: the real World).
	World *dst.World

''', 1)
s += '''
func (n *MockNetwork) world() *dst.World {
	if n.World != nil {
		return n.World
	}
	return theRealWorld()
}
'''
open('mock_transport.go', 'w').write(s)

# ---- tests: the helpers' new World parameter ----
for f in ['util_test.go', 'suspicion_test.go', 'keyring_test.go', 'security_test.go', 'state_test.go', 'memberlist_test.go', 'net_test.go']:
    s = open(f).read()
    t = s
    for fn in ['kRandomNodes(', 'randomOffset(', 'shuffleNodes(', 'moveDeadNodes(', 'newSuspicion(']:
        t = re.sub(r'(?<![\w.])' + re.escape(fn), fn + 'theRealWorld(), ', t)
    if t != s:
        open(f, 'w').write(t)

# ---- event_delegate.go: ChannelEventDelegate keeps its native channel ----
# (public API; a simulated World uses its own EventDelegate). Its tests make
# the native channel and receive through dst.RecvOnly.
import subprocess
open('event_delegate.go', 'w').write(subprocess.run(['git', 'show', '5cd2c4b:event_delegate.go'], capture_output=True, text=True, check=True).stdout)
for f in ['integ_test.go', 'state_test.go']:
    s = open(f).read()
    t = re.sub(r'(\w+) := dst\.MakeChan\[NodeEvent\]\(theRealWorld\(\), (\w+)\)', r'\1Raw := make(chan NodeEvent, \2)\n\t\1 := dst.RecvOnly(\1Raw)', s)
    t = re.sub(r'ChannelEventDelegate\{(\w+)\}', r'ChannelEventDelegate{\1Raw}', t)
    if t == s:
        sys.exit(f"manual.py: {f}: no ChannelEventDelegate sites")
    open(f, 'w').write(t)

# ---- planted bugs for the checks (DST.md 6): dstbugs.Bug(name) is false unless
# built with -tags dstbugs and named in $DSTBUG (dstbugs.go, dstbugs_on.go).
edit('state.go',
    # C1: an alive at the same incarnation overrides suspect or dead.
    ('if a.Incarnation <= state.Incarnation && !isLocalNode && !updatesNode {',
     'if (a.Incarnation < state.Incarnation || a.Incarnation == state.Incarnation && !dstbugs.Bug("alive-equal-inc")) && !isLocalNode && !updatesNode {'),
    # C2: a suspicion of the local node marks it suspect instead of refuting.
    ('''	if state.Name == m.config.Name {
		m.refute(state, s.Incarnation)''', '''	if state.Name == m.config.Name && !dstbugs.Bug("suspect-self") {
		m.refute(state, s.Incarnation)'''),
    # C3: the refutation reuses the accused incarnation (which others
    # ignore); the hook reports every refutation.
    ('''	me.Incarnation = inc

	// Decrease our health because we are being asked to refute a problem.''', '''	if dstbugs.Bug("refute-no-bump") {
		inc = accusedInc
	}
	me.Incarnation = inc
	m.dstRefuted(accusedInc, inc)

	// Decrease our health because we are being asked to refute a problem.'''),
    # C5: push-pull merges skip nodes the receiver doesn't know yet, so a
    # joining node never learns the cluster.
    ('''		case StateAlive:
			a := alive{
				Incarnation: r.Incarnation,''', '''		case StateAlive:
			if _, known := m.nodeMap[r.Name]; dstbugs.Bug("pushpull-skips-new") && !known {
				continue
			}
			a := alive{
				Incarnation: r.Incarnation,'''),
    # C10: a push-pull merge relays an alive one incarnation newer than it
    # is: a forged refutation, which overrides even a left node.
    ('''			a := alive{
				Incarnation: r.Incarnation,''', '''			if dstbugs.Bug("merge-bumps-inc") && r.Name != m.config.Name {
				r.Incarnation++
			}
			a := alive{
				Incarnation: r.Incarnation,'''),
    # C9: NotifyJoin also fires when a suspect node is alive again.
    ('''		if oldState == StateDead || oldState == StateLeft {''', '''		if oldState == StateDead || oldState == StateLeft || dstbugs.Bug("join-on-suspect") && oldState == StateSuspect {'''),
    # C4: a remote Dead is merged as Left.
    ('''	for _, r := range remote {
		switch r.State {''', '''	for _, r := range remote {
		if dstbugs.Bug("dead-as-left") && r.State == StateDead {
			r.State = StateLeft
		}
		switch r.State {'''),
)

# ---- DST hooks (dsthooks.go): the simulation tests see each change to a
# node's entry, once, after it (and its events), still under the lock.
edit('config.go', ('''	MsgpackUseNewTimeFormat bool
}''', '''	MsgpackUseNewTimeFormat bool

	// dstHooks are the deterministic simulation tests' hooks (dsthooks.go);
	// nil in production.
	dstHooks *dstHooks
}'''))
edit('state.go',
    ('''func (m *Memberlist) aliveNode(a *alive, notify dst.Chan[struct{}], bootstrap bool) {
	m.nodeLock.Lock()
	defer m.nodeLock.Unlock()''', '''func (m *Memberlist) aliveNode(a *alive, notify dst.Chan[struct{}], bootstrap bool) {
	m.nodeLock.Lock()
	defer m.nodeLock.Unlock()
	defer m.dstChanged(a.Node)'''),
    ('''func (m *Memberlist) suspectNode(s *suspect) {
	m.nodeLock.Lock()
	defer m.nodeLock.Unlock()''', '''func (m *Memberlist) suspectNode(s *suspect) {
	m.nodeLock.Lock()
	defer m.nodeLock.Unlock()
	defer m.dstChanged(s.Node)'''),
    ('''func (m *Memberlist) deadNode(d *dead) {
	m.nodeLock.Lock()
	defer m.nodeLock.Unlock()''', '''func (m *Memberlist) deadNode(d *dead) {
	m.nodeLock.Lock()
	defer m.nodeLock.Unlock()
	defer m.dstChanged(d.Node)'''),
    ('''		delete(m.nodeMap, m.nodes[i].Name)
		m.nodes[i] = nil''', '''		delete(m.nodeMap, m.nodes[i].Name)
		m.dstChanged(m.nodes[i].Name)
		m.nodes[i] = nil'''),
)

# ---- planted bugs for C10 to C15 ----
edit('net.go',

    # C11: the remote user state is dropped from every push-pull.
    ('''	return header.Join, remoteNodes, userBuf, nil''', '''	if dstbugs.Bug("pushpull-no-userstate") {
		userBuf = nil
	}
	return header.Join, remoteNodes, userBuf, nil'''),
    # C14: SendReliable loses the message's last byte.
    ('''	return m.rawSendMsgStream(conn, bufConn.Bytes(), m.config.Label)''', '''	if dstbugs.Bug("reliable-drops-tail") {
		bufConn.Truncate(bufConn.Len() - 1)
	}
	return m.rawSendMsgStream(conn, bufConn.Bytes(), m.config.Label)'''),
)
edit('memberlist.go',
    # C12: Leave's dead message carries an incarnation older than the
    # node's, so deadNode drops it (as a refutation racing Leave would).
    ('''		incarnation := state.Incarnation''', '''		incarnation := state.Incarnation
		if dstbugs.Bug("leave-stale-inc") {
			incarnation--
		}'''),
    # C13: UpdateNode's alive is older than the node's (as a refutation
    # racing UpdateNode would make it), so aliveNode drops it.
    ('''	notifyCh := dst.MakeChan[struct{}](m.world(), 0)
	m.aliveNode(&a, notifyCh, true)''', '''	if dstbugs.Bug("update-stale-inc") {
		a.Incarnation = 0
	}
	notifyCh := dst.MakeChan[struct{}](m.world(), 0)
	m.aliveNode(&a, notifyCh, true)'''),
)
edit('state.go',
    # C15: an ack completes the probe before its own.
    ('''	ah, ok := m.ackHandlers[ack.SeqNo]
	delete(m.ackHandlers, ack.SeqNo)''', '''	if _, prev := m.ackHandlers[ack.SeqNo-1]; dstbugs.Bug("ack-any-seq") && prev {
		ack.SeqNo--
	}
	ah, ok := m.ackHandlers[ack.SeqNo]
	delete(m.ackHandlers, ack.SeqNo)'''),
)

# ---- candidate fixes (DST.md 7), off unless named in $DSTBUG (dstbugs) ----
edit('memberlist.go',
    # S4: a process's sequence numbers start at random, so an ack meant
    # for an earlier process (still in flight, or from a peer that was
    # paused) almost never matches a probe of the new one.
    ('''	m.broadcasts.NumNodes = func() int {''', '''	if fixed("fix-random-seq") {
		m.sequenceNum = w.Rand().Uint32()
	}
	m.broadcasts.NumNodes = func() int {'''),
)

# ---- DST hook: a suspicion timed out (C7, C8) ----
edit('state.go',
    ('''			m.logger.Printf("[INFO] memberlist: Marking %s as failed, suspect timeout reached (%d peer confirmations)",
				state.Name, numConfirmations)
''', '''			m.logger.Printf("[INFO] memberlist: Marking %s as failed, suspect timeout reached (%d peer confirmations)",
				state.Name, numConfirmations)
			m.dstDeclared(d.Node, d.Incarnation, numConfirmations, k, m.world().Since(changeTime), min, max)
'''),
)

# ---- planted bugs for C7 and C8 ----
edit('suspicion.go',
    # C7: a suspicion times out at half its timeout.
    ('''	s.timer = w.AfterFunc(timeout, s.timeoutFn)''', '''	if dstbugs.Bug("suspicion-early") {
		timeout /= 2
	}
	s.timer = w.AfterFunc(timeout, s.timeoutFn)'''),
)
edit('state.go',
    # C8: one in twenty probes that got their ack suspect the node anyway,
    # and a suspicion's timer, firing after the node refuted it, declares
    # it dead all the same (at its new incarnation).
    ('''		timeout := ok && state.State == StateSuspect && state.StateChange.Equal(changeTime)''', '''		timeout := ok && (state.State == StateSuspect && state.StateChange.Equal(changeTime) || dstbugs.Bug("false-deaths") && state.State == StateAlive)'''),
    ('''		case 1:
			v := sel5v1
			if v.Complete {''', '''		case 1:
			v := sel5v1
			if v.Complete && dstbugs.Bug("false-deaths") && m.world().Rand().IntN(20) == 0 {
				s := suspect{Incarnation: node.Incarnation, Node: node.Name, From: m.config.Name}
				m.suspectNode(&s)
				return
			}
			if v.Complete {'''),
)

# ---- planted bug for C6 ----
edit('suspicion.go',
    # C6: a confirmation stops the suspicion timer and never restarts it,
    # so a suspicion with a confirmation never times out.
    ('''	if s.timer.Stop() {
		if remaining > 0 {''', '''	if s.timer.Stop() {
		if dstbugs.Bug("confirm-stops-timer") {
			return true
		}
		if remaining > 0 {'''),
)

# ---- S7: a DST hook after SendReliable's dial, and the candidate fix ----
edit('net.go',
    ('''	conn, err := m.transport.DialAddressTimeout(a, m.config.TCPTimeout)
	if err != nil {
		return err
	}
	defer func() {
		_ = conn.Close()
	}()

	bufConn := bytes.NewBuffer(nil)
	if err := bufConn.WriteByte(byte(userMsg)); err != nil {''', '''	conn, err := m.transport.DialAddressTimeout(a, m.config.TCPTimeout)
	if err != nil {
		return err
	}
	defer func() {
		_ = conn.Close()
	}()
	m.dstDialed()

	bufConn := bytes.NewBuffer(nil)
	if err := bufConn.WriteByte(byte(userMsg)); err != nil {'''),
    # Candidate fix for S7: the receiver acknowledges a user message once
    # it has handed it to the delegate, and SendReliable waits for that.
    ('''	return m.rawSendMsgStream(conn, bufConn.Bytes(), m.config.Label)
}''', '''	if err := m.rawSendMsgStream(conn, bufConn.Bytes(), m.config.Label); err != nil || !dstbugs.Fix("fix-reliable-ack") {
		return err
	}
	_ = conn.SetDeadline(m.world().Now().Add(m.config.TCPTimeout))
	if _, err := io.ReadFull(conn, make([]byte, 1)); err != nil {
		return fmt.Errorf("user message not acknowledged: %w", err)
	}
	return nil
}'''),
    ('''		if err := m.readUserMsg(bufConn, dec); err != nil {
			m.logger.Printf("[ERR] memberlist: Failed to receive user message: %s %s", err, LogConn(conn))
		}''', '''		if err := m.readUserMsg(bufConn, dec); err != nil {
			m.logger.Printf("[ERR] memberlist: Failed to receive user message: %s %s", err, LogConn(conn))
		} else if dstbugs.Fix("fix-reliable-ack") {
			_, _ = conn.Write([]byte{1})
		}'''),
)

# ---- S10: events after Shutdown; candidate fixes in dstfixes.go ----
edit('memberlist.go',
    ('''	nodeLock   dst.RWMutex
''', '''	nodeLock   dst.RWMutex
	// S10's candidate fixes (dstfixes.go): closing is set under nodeLock
	// by Shutdown; pendingEvents are queued under nodeLock and delivered
	// under eventLock.
	closing       bool
	pendingEvents []NodeEvent
	eventLock     dst.Mutex
'''),
    ('''	// Now tear down everything else.
	m.shutdown.Store(1)''', '''	if dstbugs.Fix("fix-s10-lock") {
		m.nodeLock.Lock()
		m.closing = true
		m.nodeLock.Unlock()
	}

	// Now tear down everything else.
	m.shutdown.Store(1)'''),
)
edit('state.go',
    ('''			m.config.Events.NotifyJoin(&state.Node)''', '''			m.notifyEvent(NodeJoin, &state.Node)'''),
    ('''			m.config.Events.NotifyUpdate(&state.Node)''', '''			m.notifyEvent(NodeUpdate, &state.Node)'''),
    ('''		m.config.Events.NotifyLeave(&state.Node)''', '''		m.notifyEvent(NodeLeave, &state.Node)'''),
    ('''func (m *Memberlist) aliveNode(a *alive, notify dst.Chan[struct{}], bootstrap bool) {
	m.nodeLock.Lock()''', '''func (m *Memberlist) aliveNode(a *alive, notify dst.Chan[struct{}], bootstrap bool) {
	defer m.flushEvents() // after the unlock (S10's fix-s10-unlock)
	m.nodeLock.Lock()'''),
    ('''func (m *Memberlist) deadNode(d *dead) {
	m.nodeLock.Lock()''', '''func (m *Memberlist) deadNode(d *dead) {
	defer m.flushEvents() // after the unlock (S10's fix-s10-unlock)
	m.nodeLock.Lock()'''),
)

# ---- S1 (DST.md 7, round 2 A7): Node.State kept with the node map's ----
edit('state.go',
    ('''		if state.State != StateAlive {
			state.State = StateAlive
			state.StateChange = m.world().Now()
		}
''', '''		if state.State != StateAlive {
			state.State = StateAlive
			state.StateChange = m.world().Now()
		}
		if fixed("fix-node-state") {
			state.Node.State = state.State
		}
'''),
    ('''	state.State = StateSuspect
	changeTime := m.world().Now()''', '''	state.State = StateSuspect
	if fixed("fix-node-state") {
		state.Node.State = state.State
	}
	changeTime := m.world().Now()'''),
    ('''	if d.Node == d.From {
		state.State = StateLeft
	} else {
		state.State = StateDead
	}
''', '''	if d.Node == d.From {
		state.State = StateLeft
	} else {
		state.State = StateDead
	}
	if fixed("fix-node-state") {
		state.Node.State = state.State
	}
'''),
)

# ---- #132 (round 2 A1): a refused join returns an error (fix-merge-refusal) ----
edit('net.go',
    ('''		join, remoteNodes, userState, err := m.readRemoteState(bufConn, dec)
		if err != nil {
			m.logger.Printf("[ERR] memberlist: Failed to read remote state: %s %s", err, LogConn(conn))
			return
		}
''', '''		join, remoteNodes, userState, err := m.readRemoteState(bufConn, dec)
		if err != nil {
			m.logger.Printf("[ERR] memberlist: Failed to read remote state: %s %s", err, LogConn(conn))
			return
		}

		// #132's candidate fix: ask the merge delegate before sending our
		// state, so a refused joiner gets an error, not the cluster.
		asked := false
		if fixed("fix-merge-refusal") && join {
			if err := m.verifyProtocol(remoteNodes); err != nil {
				m.logger.Printf("[ERR] memberlist: Failed push/pull merge: %s %s", err, LogConn(conn))
				return
			}
			if err := m.notifyMerge(remoteNodes); err != nil {
				m.logger.Printf("[ERR] memberlist: Refused push/pull merge: %s %s", err, LogConn(conn))
				return
			}
			asked = true
		}
'''),
    ('''		if err := m.mergeRemoteState(join, remoteNodes, userState); err != nil {
			m.logger.Printf("[ERR] memberlist: Failed push/pull merge: %s %s", err, LogConn(conn))
			return
		}''', '''		if err := m.mergeRemote(join, join && !asked, remoteNodes, userState); err != nil {
			m.logger.Printf("[ERR] memberlist: Failed push/pull merge: %s %s", err, LogConn(conn))
			return
		}'''),
    ('''func (m *Memberlist) mergeRemoteState(join bool, remoteNodes []pushNodeState, userBuf []byte) error {
	if err := m.verifyProtocol(remoteNodes); err != nil {
		return err
	}

	// Invoke the merge delegate if any
	if join && m.config.Merge != nil {
		nodes := make([]*Node, len(remoteNodes))''', '''func (m *Memberlist) mergeRemoteState(join bool, remoteNodes []pushNodeState, userBuf []byte) error {
	return m.mergeRemote(join, join, remoteNodes, userBuf)
}

// mergeRemote is mergeRemoteState, asking the merge delegate only if ask.
func (m *Memberlist) mergeRemote(join, ask bool, remoteNodes []pushNodeState, userBuf []byte) error {
	if err := m.verifyProtocol(remoteNodes); err != nil {
		return err
	}

	// Invoke the merge delegate if any
	if ask {
		if err := m.notifyMerge(remoteNodes); err != nil {
			return err
		}
	}

	// Merge the membership state
	m.mergeState(remoteNodes)

	// Invoke the delegate for user state
	if userBuf != nil && m.config.Delegate != nil {
		m.config.Delegate.MergeRemoteState(userBuf, join)
	}
	return nil
}

// notifyMerge asks the merge delegate, if any, about a join's peers.
func (m *Memberlist) notifyMerge(remoteNodes []pushNodeState) error {
	if m.config.Merge != nil {
		nodes := make([]*Node, len(remoteNodes))'''),
    ('''		if err := m.config.Merge.NotifyMerge(nodes); err != nil {
			return err
		}
	}

	// Merge the membership state
	m.mergeState(remoteNodes)

	// Invoke the delegate for user state
	if userBuf != nil && m.config.Delegate != nil {
		m.config.Delegate.MergeRemoteState(userBuf, join)
	}
	return nil
}''', '''		return m.config.Merge.NotifyMerge(nodes)
	}
	return nil
}'''),
)
edit('memberlist.go',
    ('''				m.logger.Printf("[DEBUG] memberlist: %v", err)
				continue
			}
			numSuccess++''', '''				m.logger.Printf("[DEBUG] memberlist: %v", err)
				if dstbugs.Bug("join-counts-failures") {
					numSuccess++
				}
				continue
			}
			numSuccess++'''),
)

# plant for C16's second half (C5 with foreign nodes split off)
edit('net.go',
    ('''			if err := m.notifyMerge(remoteNodes); err != nil {
				m.logger.Printf("[ERR] memberlist: Refused push/pull merge: %s %s", err, LogConn(conn))
				return
			}''', '''			if err := m.notifyMerge(remoteNodes); err != nil {
				m.logger.Printf("[ERR] memberlist: Refused push/pull merge: %s %s", err, LogConn(conn))
				if dstbugs.Bug("merge-ignores-refusal") {
					m.mergeState(remoteNodes)
				}
				return
			}'''),
)

# ---- #149 (round 2 A2): the TCP fallback's deadline from its own start ----
edit('state.go',
    ('''		m.world().Go(func() {
			defer fallbackCh.Close()
			didContact, err := m.sendPingAndWaitForAck(node.FullAddress(), ping, deadline)''', '''		m.world().Go(func() {
			defer fallbackCh.Close()
			if dstbugs.Bug("fallback-never") {
				return
			}
			deadline := deadline
			if fixed("fix-fallback-deadline") {
				deadline = m.world().Now().Add(probeInterval) // #149's proposal
			}
			m.dstFallback(node.Name, deadline)
			didContact, err := m.sendPingAndWaitForAck(node.FullAddress(), ping, deadline)'''),
)

# ---- #217/#140 (round 2 A5): Join after Leave errors (fix-join-after-leave) ----
edit('memberlist.go',
    ('''func (m *Memberlist) Join(existing []string) (int, error) {
	numSuccess := 0''', '''func (m *Memberlist) Join(existing []string) (int, error) {
	if fixed("fix-join-after-leave") && m.hasLeft() {
		return 0, errLeft // Leave is final for this instance: create a new one
	}
	numSuccess := 0'''),
)

# ---- S2/S3 (round 2 A6): a refutation racing UpdateNode or Leave ----
edit('memberlist.go',
    ('''	if dstbugs.Bug("update-stale-inc") {
		a.Incarnation = 0
	}
	notifyCh := dst.MakeChan[struct{}](m.world(), 0)
	m.aliveNode(&a, notifyCh, true)''', '''	if dstbugs.Bug("update-stale-inc") {
		a.Incarnation = 0
	}
	notifyCh := dst.MakeChan[struct{}](m.world(), 0)
	m.dstSelfRace("update")
	m.aliveNode(&a, notifyCh, true)
	// S2's candidate fix: a refutation that took a higher incarnation in
	// between made aliveNode drop ours; advertise again above it.
	for try := 0; fixed("fix-retry-self-inc") && try < 3 && m.selfIncAbove(a.Incarnation); try++ {
		a.Incarnation = m.nextIncarnation()
		notifyCh = dst.MakeChan[struct{}](m.world(), 0)
		m.aliveNode(&a, notifyCh, true)
	}'''),
    ('''			From:        name,
		}
		m.deadNode(&d)
''', '''			From:        name,
		}
		m.dstSelfRace("leave")
		m.deadNode(&d)
		// S3's candidate fix: likewise for the leave's dead message.
		for try := 0; fixed("fix-retry-self-inc") && try < 3; try++ {
			m.nodeLock.RLock()
			s := m.nodeMap[name]
			left, inc := s.State == StateLeft, s.Incarnation
			m.nodeLock.RUnlock()
			if left {
				break
			}
			d.Incarnation = inc
			m.deadNode(&d)
		}
'''),
)

# plant for C19 (round 2 A4): push-pull sends a dead node as alive
edit('net.go',
    ('''		localNodes[idx].State = n.State
''', '''		localNodes[idx].State = n.State
		if dstbugs.Bug("pushpull-revives-dead") && n.State == StateDead {
			localNodes[idx].State = StateAlive
		}
'''),
)

# plant for C18 (round 2 A3, #311): push-pull's news of our own death is ignored
edit('state.go',
    ('''		if dstbugs.Bug("dead-as-left") && r.State == StateDead {
			r.State = StateLeft
		}
		switch r.State {''', '''		if dstbugs.Bug("dead-as-left") && r.State == StateDead {
			r.State = StateLeft
		}
		if dstbugs.Bug("merge-ignores-dead-self") && r.Name == m.config.Name && r.State != StateAlive {
			continue // never refuted: a stale death of ours stays
		}
		switch r.State {'''),
)

# plant for big meta (round 2 A10): another node's meta stored truncated.
# (Truncating it in push-pull instead heals itself: the node refutes an
# alive about itself whose meta isn't its own.)
edit('state.go',
    ('''		// Update the state and incarnation number
		state.Incarnation = a.Incarnation
		state.Meta = a.Meta''', '''		// Update the state and incarnation number
		state.Incarnation = a.Incarnation
		state.Meta = a.Meta
		if dstbugs.Bug("meta-truncated") && !isLocalNode && len(state.Meta) > 256 {
			state.Meta = state.Meta[:256]
		}'''),
)

# plant for C23 (round 2 A12): an address change accepted whatever the state
edit('state.go',
    ('''			if state.State == StateLeft || (state.State == StateDead && canReclaim) {''', '''			if state.State == StateLeft || (state.State == StateDead && canReclaim) || dstbugs.Bug("reclaim-ignores-state") && a.Incarnation >= state.Incarnation {'''),
)

# ---- round 2 A14: push-pull handlers counted (hook), and a planted leak ----
edit('net.go',
    ('''		numConcurrent := m.pushPullReq.Add(1)
		defer m.pushPullReq.Add(^uint32(0))

		// Check if we have too many open push/pull requests
		if numConcurrent >= maxPushPullRequests {
			m.logger.Printf("[ERR] memberlist: Too many pending push/pull requests")
			return
		}''', '''		numConcurrent := m.pushPullReq.Add(1)
		m.dstPushPull(1, false)
		defer m.dstPushPull(-1, false)
		if !dstbugs.Bug("pushpull-handler-leaks") {
			defer m.pushPullReq.Add(^uint32(0))
		}

		// Check if we have too many open push/pull requests
		if numConcurrent >= maxPushPullRequests {
			m.dstPushPull(0, true)
			m.logger.Printf("[ERR] memberlist: Too many pending push/pull requests")
			return
		}'''),
)

# ---- S6/#306 (round 2 A16): Members and LocalNode hand out copies (fix-copy-nodes) ----
edit('memberlist.go',
    ('''	state := m.nodeMap[m.config.Name]
	return &state.Node
}''', '''	state := m.nodeMap[m.config.Name]
	if fixed("fix-copy-nodes") {
		n := state.Node
		return &n
	}
	return &state.Node
}'''),
    ('''		if !n.DeadOrLeft() {
			nodes = append(nodes, &n.Node)
		}''', '''		if !n.DeadOrLeft() && fixed("fix-copy-nodes") {
			c := n.Node
			nodes = append(nodes, &c)
		} else if !n.DeadOrLeft() {
			nodes = append(nodes, &n.Node)
		}'''),
)

# ---- N4 (DST.md 18): a reliable user message names its target (fix-user-msg-target) ----
edit('net.go',
    ('''type userMsgHeader struct {
	UserMsgLen int // Encodes the byte lengh of user state
}''', '''type userMsgHeader struct {
	UserMsgLen int // Encodes the byte lengh of user state
	// Node is the target's name, with N4's candidate fix: the receiver
	// drops a message for another node (one at an address it has left).
	Node string `codec:",omitempty"`
}'''),
    ('''	header := userMsgHeader{UserMsgLen: len(sendBuf)}''', '''	header := userMsgHeader{UserMsgLen: len(sendBuf)}
	if fixed("fix-user-msg-target") {
		header.Node = a.Name
	}'''),
    ('''	if header.UserMsgLen < 0 || header.UserMsgLen > maxUserMsgBytes {
		return fmt.Errorf("user message length (%d) exceeds limit", header.UserMsgLen)
	}''', '''	if header.UserMsgLen < 0 || header.UserMsgLen > maxUserMsgBytes {
		return fmt.Errorf("user message length (%d) exceeds limit", header.UserMsgLen)
	}
	if fixed("fix-user-msg-target") && header.Node != "" && header.Node != m.config.Name {
		return fmt.Errorf("user message for unexpected node %s", header.Node)
	}'''),
)

# ---- N6 (DST.md 19): UpdateNode errors on a meta whose alive can't fit a packet (fix-meta-fits-packet) ----
edit('memberlist.go',
    ('''	notifyCh := dst.MakeChan[struct{}](m.world(), 0)
	m.dstSelfRace("update")''', '''	if fixed("fix-meta-fits-packet") {
		// N6's candidate fix: gossip skips a message larger than a packet,
		// so such an update would never be broadcast; say so now.
		if err := m.aliveFitsPacket(&a); err != nil {
			return err
		}
	}
	notifyCh := dst.MakeChan[struct{}](m.world(), 0)
	m.dstSelfRace("update")'''),
)

# plant for C14 under S7's fix (round 2 R2): the message acked, never delivered
edit('net.go',
    ('''	case userMsg:
		if err := m.readUserMsg(bufConn, dec); err != nil {''', '''	case userMsg:
		if dstbugs.Bug("reliable-acks-undelivered") && dstbugs.Fix("fix-reliable-ack") {
			_, _ = conn.Write([]byte{1}) // acked, but never read or delivered
			return
		}
		if err := m.readUserMsg(bufConn, dec); err != nil {'''),
)

# ---- round 2 R3: hooks for C25 (a failed probe tries its TCP fallback) ----
edit('state.go',
    ('''	if (!disableTcpPings) && (node.PMax >= 3) {
		m.world().Go(func() {
			defer fallbackCh.Close()''', '''	if (!disableTcpPings) && (node.PMax >= 3) {
		m.dstFallbackWanted(node.Name)
		m.world().Go(func() {
			defer fallbackCh.Close()'''),
    ('''	for didContact := range fallbackCh.All() {
		if didContact {
			m.logger.Printf("[WARN] memberlist: Was able to connect to %s over TCP but UDP probes failed, network may be misconfigured", node.Name)
			return
		}
	}''', '''	for didContact := range fallbackCh.All() {
		if didContact {
			m.logger.Printf("[WARN] memberlist: Was able to connect to %s over TCP but UDP probes failed, network may be misconfigured", node.Name)
			return
		}
	}
	m.dstFallbackDone(node.Name)'''),
)

# ---- round 2 A13: plant alive-delegate-ignored ----
edit('state.go',
    ('''		if err := m.config.Alive.NotifyAlive(node); err != nil {
			m.logger.Printf''', '''		if err := m.config.Alive.NotifyAlive(node); err != nil && !dstbugs.Bug("alive-delegate-ignored") {
			m.logger.Printf'''),
)

# ---- dstbugs (round 2): the switches are go-dst-kit's dstbugs.Bug and
# dstbugs.Fix; each library file that switches imports it ----
import glob
for f in sorted(glob.glob('*.go')):
    s = open(f).read()
    imp = '\t"github.com/prince776/go-dst-kit/dstbugs"\n'
    if 'dstbugs.' not in s or imp in s:
        continue
    d = '\t"github.com/prince776/go-dst-kit/dst"\n'
    if d in s:
        s = s.replace(d, d + imp, 1)
    else:
        s = s.replace('import (\n', 'import (\n' + imp, 1)
    open(f, 'w').write(s)

# ---- round 2 A8: plant keyring-keeps-removed ----
edit('keyring.go',
    ('''	if bytes.Equal(key, k.keys[0]) {
		return fmt.Errorf("removing the primary key is not allowed")
	}
	for i, installedKey := range k.keys {''', '''	if bytes.Equal(key, k.keys[0]) {
		return fmt.Errorf("removing the primary key is not allowed")
	}
	if dstbugs.Bug("keyring-keeps-removed") {
		return nil // reports it removed, and keeps decrypting with it
	}
	for i, installedKey := range k.keys {'''),
)
edit('keyring.go', ('\t"github.com/prince776/go-dst-kit/dst"\n', '\t"github.com/prince776/go-dst-kit/dst"\n\t"github.com/prince776/go-dst-kit/dstbugs"\n'))

# ---- round 2, N7: a Join in flight at Leave or Shutdown keeps pushing state (fix-join-in-flight) ----
edit('memberlist.go',
    ('''		for _, addr := range addrs {
			hp := joinHostPort(addr.ip.String(), addr.port)
			a := Address{Addr: hp, Name: addr.nodeName}
			if err := m.pushPullNode(a, true); err != nil {''', '''		for _, addr := range addrs {
			if fixed("fix-join-in-flight") && m.hasShutdown() {
				// N7's candidate fix: a Join that Shutdown overtook stops,
				// rather than push the instance's state on. (After Leave
				// alone, it is C20's, fix-join-after-leave.)
				return numSuccess, multierror.Append(errs, errShutdown)
			}
			hp := joinHostPort(addr.ip.String(), addr.port)
			a := Address{Addr: hp, Name: addr.nodeName}
			if err := m.pushPullNode(a, true); err != nil {'''),
)
edit('state.go',
    ('''func (m *Memberlist) pushPullNode(a Address, join bool) error {
	defer metrics.MeasureSinceWithLabels([]string{"memberlist", "pushPullNode"}, m.world().Now(), m.metricLabels)
''', '''func (m *Memberlist) pushPullNode(a Address, join bool) error {
	defer metrics.MeasureSinceWithLabels([]string{"memberlist", "pushPullNode"}, m.world().Now(), m.metricLabels)
	if m.hasShutdown() {
		// An exchange starting after Shutdown: a Join's next address, or
		// a periodic push-pull whose tick came just before (N7).
		m.dstPushedAfterShutdown()
		if fixed("fix-join-in-flight") {
			return errShutdown
		}
	}
'''),
)

# ---- round 3: a hook at each completed push-pull merge (both sides), so
# C5 can tell whether a pair has exchanged state (N2's mask with push-pull
# on). It only observes.
edit('state.go',
    ('\tif err := m.mergeRemoteState(join, remote, userState); err != nil {\n\t\treturn err\n\t}\n\treturn nil\n}', '\tif err := m.mergeRemoteState(join, remote, userState); err != nil {\n\t\treturn err\n\t}\n\tm.dstMerged(a.Addr)\n\treturn nil\n}'),
)
edit('net.go',
    ('\t\tif err := m.mergeRemote(join, join && !asked, remoteNodes, userState); err != nil {\n\t\t\tm.logger.Printf("[ERR] memberlist: Failed push/pull merge: %s %s", err, LogConn(conn))\n\t\t\treturn\n\t\t}\n\tcase pingMsg:', '\t\tif err := m.mergeRemote(join, join && !asked, remoteNodes, userState); err != nil {\n\t\t\tm.logger.Printf("[ERR] memberlist: Failed push/pull merge: %s %s", err, LogConn(conn))\n\t\t\treturn\n\t\t}\n\t\tm.dstMergedConn(conn)\n\tcase pingMsg:'),
)

# ---- round 3: N6's candidate fix on the creation path (join flood, guided
# path 88/@321390:1038224948625977791): setAlive refuses a NodeMeta whose
# alive no gossip packet holds, as UpdateNode does.
edit('memberlist.go',
    ('\t\tVsn:         m.config.BuildVsnArray(),\n\t}\n\tm.aliveNode(&a, dst.Chan[struct{}]{}, true)\n\n\treturn nil\n}', '\t\tVsn:         m.config.BuildVsnArray(),\n\t}\n\tif fixed("fix-meta-fits-packet") && !dstbugs.Bug("upstream-meta-fits-packet-create") {\n\t\t// N6\'s candidate fix, the creation path: a NodeMeta whose alive\n\t\t// no gossip packet holds is refused here, as UpdateNode refuses\n\t\t// it, rather than leave every alive of the node (its refutations\n\t\t// too) to spread by push-pull alone. (upstream-meta-fits-packet-\n\t\t// create turns this half off alone, for its regression test.)\n\t\tif err := m.aliveFitsPacket(&a); err != nil {\n\t\t\treturn err\n\t\t}\n\t}\n\tm.aliveNode(&a, dst.Chan[struct{}]{}, true)\n\n\treturn nil\n}'),
)

# ---- round 2: S7's candidate fix acks with a byte no stream response starts with ----
# (hunt seed 85: with encryption being enabled live, a receiver refused a
# plaintext stream with an error response, whose first byte the sender
# took for the ack.)
edit('net.go',
    ('''			_, _ = conn.Write([]byte{1}) // acked, but never read or delivered''', '''			_, _ = conn.Write([]byte{reliableAck}) // acked, but never read or delivered'''),
    ('''		} else if dstbugs.Fix("fix-reliable-ack") {
			_, _ = conn.Write([]byte{1})
		}''', '''		} else if dstbugs.Fix("fix-reliable-ack") {
			_, _ = conn.Write([]byte{reliableAck})
		}'''),
    ('''	if _, err := io.ReadFull(conn, make([]byte, 1)); err != nil {
		return fmt.Errorf("user message not acknowledged: %w", err)
	}
	return nil
}''', '''	ack := make([]byte, 1)
	if _, err := io.ReadFull(conn, ack); err != nil {
		return fmt.Errorf("user message not acknowledged: %w", err)
	}
	if ack[0] != reliableAck {
		return fmt.Errorf("user message not acknowledged: the receiver answered with a message of type %d", ack[0])
	}
	return nil
}

// reliableAck is S7's candidate fix's acknowledgement: a byte no message
// type (0 to 13, and 244 for a label) shares, so a receiver's error
// response is never taken for it.
const reliableAck = 0xac'''),
)
