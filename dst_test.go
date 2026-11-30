package memberlist

// The sweeps (DST.md 9). Each seed draws a cluster (dst_cluster_test.go).

import (
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"
	"github.com/prince776/go-dst-kit/faults"
)

// sweep runs spec under faults with the common checks.
func sweep(t *testing.T, o dsttest.Options, spec clusterSpec) {
	t.Helper()
	dsttest.Run(t, o, setup(o, spec))
}

// setup is a run of spec under o: the cluster and the common checks.
func setup(o dsttest.Options, spec clusterSpec) func(h *dsttest.Harness) {
	return func(h *dsttest.Harness) {
		c := newCluster(h, spec)
		c.begin(o)
		c.checkConvergence(h)
		if o.Faults.Enables("host.lose") {
			c.checkCompleteness(h, true)
		}
		h.Expect("node joined at boot", "cluster converged", "user state converged", "probe completed", "message delivered", "node left and shut down")
	}
}

// full is the full tier's configuration: every base, any time scale up
// to 1, phases long enough for the slowest (WAN at full scale: its bound
// B runs to several minutes).
var full = clusterSpec{}

func fullOpts(f fault.Mix) dsttest.Options {
	return dsttest.Options{Seeds: 20, Faults: f, FaultPhase: 60 * time.Second, RecoveryPhase: 15 * time.Minute, MaxSteps: 100_000_000}
}

// TestDSTFull (DST_FULL=1): the full tier, one sub-test per fault class.
func TestDSTFull(t *testing.T) {
	if os.Getenv("DST_FULL") == "" {
		t.Skip("DST_FULL=1 to run")
	}
	for _, cl := range faultClasses {
		t.Run(cl.name, func(t *testing.T) {
			spec := full
			spec.agentOff, spec.foreign, spec.mass, spec.moving = cl.agentOff, cl.foreign, cl.mass, cl.moving
			sweep(t, fullOpts(cl.f), spec)
		})
	}
}

// faultClasses are the sweeps' fault classes.
var faultClasses = []struct {
	name     string
	f        fault.Mix
	agentOff bool
	foreign  bool
	mass     bool
	moving   bool
}{
	{"Smoke", fault.Mix{}, false, false, false, false},
	{"Crashes", fault.Enable("host.power-loss", "process.kill", "points.latency"), false, false, false, false},
	{"Partitions", fault.Enable("link.cut"), false, false, false, false},
	{"Network", fault.Enable(faults.Network...), false, false, false, false},
	{"Pauses", fault.Enable("host.pause"), false, false, false, false},
	{"Gray", fault.Enable(faults.Gray...), false, false, false, false},
	{"Loss", fault.Enable("host.lose"), false, false, false, false},
	{"AgentOff", fault.Enable("host.power-loss", "process.kill", "link.cut", "host.pause", "points.latency"), true, false, false, false},
	{"Everything", fault.Enable("host.power-loss", "process.kill", "link.cut", "host.pause", "points.latency").Enable(faults.Network...).Enable(faults.Gray...), false, false, false, false},
	{"Foreign", fault.Enable("host.power-loss", "process.kill", "link.cut", "host.pause", "points.latency").Enable(faults.Network...).Enable(faults.Gray...), false, true, false, false},
	{"MassRestart", fault.Enable("process.kill", "host.mass-restart", "points.latency").Set("host.mass-restart", fault.Level(1, 1)), false, false, true, false},
	{"Moving", fault.Enable("host.power-loss", "process.kill", "link.cut", "points.latency").Enable(faults.Network...), false, false, false, true},
}

// TestDSTRelaxationReport (DST_RELAX=Class,Class): for each class, at the
// full tier, how many seeds lean on each relaxation of a check.
func TestDSTRelaxationReport(t *testing.T) {
	want := os.Getenv("DST_RELAX")
	if want == "" {
		t.Skip("DST_RELAX=Loss,AgentOff to run")
	}
	markers := []string{
		"C13 relaxed: an UpdateNode whose process died mid-call",
		"C8 relaxed: excused only by the push-pull interval",
		"C5 not required: isolated too long without the agent",
		"C5 weakened: suspicions go on after the faults",
		"C5 not required: false deaths go on after the faults",
		"user state convergence not required: slow links break push-pull",
	}
	for _, cl := range faultClasses {
		if !slices.Contains(strings.Split(want, ","), cl.name) {
			continue
		}
		o := fullOpts(cl.f)
		o.Seeds, o.DeterminismChecks, o.KeepGoing = 200, -1, true
		spec := full
		spec.agentOff, spec.foreign, spec.mass, spec.moving = cl.agentOff, cl.foreign, cl.mass, cl.moving
		rep := dsttest.Sweep(o, setup(o, spec))
		counts := map[string]int{}
		failed := 0
		for _, r := range rep.Results {
			if r.Err != nil {
				failed++
				t.Logf("%s seed %d failed: %v", cl.name, r.Seed, r.Err)
			}
			for _, m := range markers {
				if r.Coverage[m] > 0 {
					counts[m]++
				}
			}
		}
		for _, m := range markers {
			t.Logf("%s: %d of %d seeds (%d failed): %q", cl.name, counts[m], len(rep.Results), failed, m)
		}
	}
}

// TestDSTEnvelopeReport (DST_REPORT=1) tabulates, per fault class, how
// many seeds had their probe timeout raised to the network's RTT and how
// many sit inside C8's accuracy envelope (D5).
func TestDSTEnvelopeReport(t *testing.T) {
	if os.Getenv("DST_REPORT") == "" {
		t.Skip("DST_REPORT=1 to run")
	}
	seeds := 50
	classes := []struct {
		name string
		f    fault.Mix
	}{
		{"Network", fault.Enable(faults.Network...)},
		{"Gray", fault.Enable(faults.Gray...)},
		{"Everything", fault.Enable("host.power-loss", "process.kill", "link.cut", "host.pause", "points.latency").Enable(faults.Network...).Enable(faults.Gray...)},
	}
	for _, cl := range classes {
		o := quickOpts(cl.f)
		o.Seeds, o.DeterminismChecks, o.KeepGoing = seeds, -1, true
		rep := dsttest.Sweep(o, setup(o, quick))
		var raised, in, raisedIn, failed, c5weak, c5off, c11off int
		for _, r := range rep.Results {
			ra, ok := r.Coverage["probe timeout raised to the network's p99 RTT"] > 0, r.Coverage["seed inside the accuracy envelope"] > 0
			if r.Err != nil {
				failed++
				t.Logf("%s seed %d failed: %v", cl.name, r.Seed, r.Err)
			}
			if ra {
				raised++
			}
			if ok {
				in++
			}
			if ra && ok {
				raisedIn++
			}
			if r.Coverage["C5 weakened: suspicions go on after the faults"] > 0 {
				c5weak++
			}
			if r.Coverage["C5 not required: false deaths go on after the faults"] > 0 {
				c5off++
			}
			if r.Coverage["user state convergence not required: slow links break push-pull"] > 0 {
				c11off++
			}
		}
		t.Logf("%s: %d seeds, %d failed; raised %d; inside the envelope %d (%.0f%%); raised and inside %d of %d; C5 weakened %d, not required %d; C11 not required %d", cl.name, len(rep.Results), failed, raised, in, 100*float64(in)/float64(len(rep.Results)), raisedIn, raised, c5weak, c5off, c11off)
	}
}

// quick is the Local configuration at a fifth of its timescale or less:
// the quick tier.
var quick = clusterSpec{base: "local", maxScale: 0.2}

func quickOpts(f fault.Mix) dsttest.Options {
	return dsttest.Options{Seeds: 20, Faults: f, FaultPhase: 10 * time.Second, RecoveryPhase: 60 * time.Second}
}

// TestDSTSmoke: scheduling only.
func TestDSTSmoke(t *testing.T) { sweep(t, quickOpts(fault.Mix{}), quick) }

// TestDSTCrashes: crashes and kills, each process restarting empty.
func TestDSTCrashes(t *testing.T) {
	sweep(t, quickOpts(fault.Enable("host.power-loss", "process.kill", "points.latency")), quick)
}

// TestDSTPartitions: partitions, symmetric and one way.
func TestDSTPartitions(t *testing.T) { sweep(t, quickOpts(fault.Enable("link.cut")), quick) }

// TestDSTNetwork: datagram loss and duplication, resets, latency spikes.
func TestDSTNetwork(t *testing.T) { sweep(t, quickOpts(fault.Enable(faults.Network...)), quick) }

// TestDSTPauses: machines paused (GC, VM stalls) up to 2s.
func TestDSTPauses(t *testing.T) { sweep(t, quickOpts(fault.Enable("host.pause")), quick) }

// TestDSTGray: slow and lossy links, UDP blackholes, slow machines.
func TestDSTGray(t *testing.T) { sweep(t, quickOpts(fault.Enable(faults.Gray...)), quick) }

// TestDSTLoss: machines lost for good, nothing else (C6).
func TestDSTLoss(t *testing.T) { sweep(t, quickOpts(fault.Enable("host.lose")), quick) }

// TestDSTAgentOff (D4): no reconnecting agent (retry-join at boot only),
// under crashes, partitions and pauses. Convergence must hold whenever no
// isolation outlasted what gossip to the dead heals.
func TestDSTAgentOff(t *testing.T) {
	spec := quick
	spec.agentOff = true
	sweep(t, quickOpts(fault.Enable("host.power-loss", "process.kill", "link.cut", "host.pause", "points.latency")), spec)
}

// TestDSTEverything: every class memberlist's contract covers.
func TestDSTEverything(t *testing.T) {
	sweep(t, quickOpts(fault.Enable("host.power-loss", "process.kill", "link.cut", "host.pause", "points.latency").Enable(faults.Network...).Enable(faults.Gray...)), quick)
}

// TestDSTForeign (A1, #132): one or two nodes of another datacenter
// beside the cluster, whose members refuse their joins, under every
// class Everything has.
func TestDSTForeign(t *testing.T) {
	spec := quick
	spec.foreign = true
	sweep(t, quickOpts(fault.Enable("host.power-loss", "process.kill", "link.cut", "host.pause", "points.latency").Enable(faults.Network...).Enable(faults.Gray...)), spec)
}

// TestDSTMassRestart (A3, #311): most machines killed at once, now and
// then (a power event, a fast rolling deploy), and ordinary kills; push-
// pull off in a quarter of the seeds.
func TestDSTMassRestart(t *testing.T) {
	spec := quick
	spec.mass = true
	sweep(t, quickOpts(fault.Enable("process.kill", "host.mass-restart", "points.latency").Set("host.mass-restart", fault.Level(1, 1))), spec)
}

// TestDSTMoving (A12): a node whose machine went down may come back on a
// spare machine, with a new address, under crashes, partitions and
// network faults.
func TestDSTMoving(t *testing.T) {
	spec := quick
	spec.moving = true
	sweep(t, quickOpts(fault.Enable("host.power-loss", "process.kill", "link.cut", "points.latency").Enable(faults.Network...)), spec)
}

// TestDSTLarge (A9, R1, R4): 16 to 32 nodes under mass restarts, kills,
// partitions and loss, with join seeds (push-pull off in a quarter). Big
// state (A10) is drawn as everywhere.
func TestDSTLarge(t *testing.T) {
	spec := quick
	spec.large, spec.mass = true, true
	o := quickOpts(fault.Enable("process.kill", "link.cut", "host.lose", "host.mass-restart", "points.latency").Set("host.mass-restart", fault.Level(1, 1)))
	if s := os.Getenv("DST_LARGE_SEEDS"); s != "" {
		o.Seeds, _ = strconv.Atoi(s)
	}
	sweep(t, o, spec)
}

// TestDSTJoinFlood (round 3, #259's reach): TestDSTLarge's class with
// every node's join at boot run as 8 to 16 Joins at once, the join storm
// and its slow delegate on, so a mass restart puts more than
// maxPushPullRequests incoming push-pulls on a seed (C24 and the refusal
// path). Its own test: it moves no other class's seeds.
// DST_JOINFLOOD_SEEDS sets the seeds.
func TestDSTJoinFlood(t *testing.T) {
	spec := quick
	spec.large, spec.mass, spec.joinFlood = true, true, true
	o := quickOpts(fault.Enable("process.kill", "link.cut", "host.lose", "host.mass-restart", "points.latency").Set("host.mass-restart", fault.Level(1, 1)))
	if s := os.Getenv("DST_JOINFLOOD_SEEDS"); s != "" {
		o.Seeds, _ = strconv.Atoi(s)
	}
	if os.Getenv("DST_JOINFLOOD_REPORT") == "" {
		sweep(t, o, spec)
		return
	}
	// The coverage report, every fix on: each seed's handler peak and
	// refusals, steps and time.
	on := strings.Join(combinedFixes, ",")
	if v := os.Getenv("DST_JOINFLOOD_EXTRA"); v != "" {
		on += "," + v // more switches, for a comparison
	}
	defer setSwitches(on)()
	o.KeepGoing, o.DeterminismChecks = true, -1
	if v, err := strconv.ParseUint(os.Getenv("DST_JOINFLOOD_FIRST"), 10, 64); err == nil && v > 0 {
		o.FirstSeed = v // with DST_JOINFLOOD_SEEDS=1, a replay (-dst.v for its log)
	}
	if os.Getenv("DST_JOINFLOOD_LOG") != "" { // one seed's log
		p := dsttest.Path{Seed: o.FirstSeed}
		if v := os.Getenv("DST_JOINFLOOD_PATH"); v != "" {
			var err error
			if p, err = dsttest.ParsePath(v); err != nil {
				t.Fatal(err)
			}
		}
		if v, err := time.ParseDuration(os.Getenv("DST_JOINFLOOD_LONGER")); err == nil {
			o.RecoveryPhase += v // a replay with a longer recovery: how a failure at the end goes on
		}
		r := dsttest.RunPath(p, o, setup(o, spec), t.Logf)
		t.Logf("seed %d: %v", p.Seed, r.Err)
		return
	}
	start := time.Now()
	var rep dsttest.Report
	arm := "plain"
	if os.Getenv("DST_JOINFLOOD_GUIDED") != "" {
		// Guided, steering by progress (the handler peak) and markers
		// (the refusal marker among them).
		arm = "guided"
		o.Explore, o.ExploreBy = o.Seeds, "markers,progress"
		rep = dsttest.Explore(o, setup(o, spec))
	} else {
		rep = dsttest.Sweep(o, setup(o, spec))
	}
	var peaks []int64
	var refusals []int
	seedsRefused, total, forks := 0, 0, 0
	for _, r := range rep.Results {
		p, n := r.ProgressMax["push-pull handlers at one node"], r.Coverage["a push-pull refused as too many"]
		peaks, refusals = append(peaks, p), append(refusals, n)
		total += n
		if n > 0 {
			seedsRefused++
		}
		if len(r.Path.Forks) > 0 {
			forks++
		}
		if os.Getenv("DST_JOINFLOOD_EACH") != "" {
			t.Logf("run %v: handler peak %d, refusals %d, %d steps, %v wall", r.Path, p, n, r.Steps, r.Wall.Round(time.Millisecond))
		}
		if r.Err != nil {
			t.Logf("FAILED %v (%s): %.400v", r.Path, r.Via, r.Err)
		}
	}
	slices.Sort(peaks)
	slices.Sort(refusals)
	q := func(f float64) int { return min(len(peaks)-1, int(f*float64(len(peaks)))) }
	t.Logf("%s: %d runs (%d forks), %d failed, %v", arm, rep.Runs, forks, len(rep.Failed), time.Since(start).Round(time.Second))
	at128 := 0
	for _, p := range peaks {
		if p >= 128 {
			at128++
		}
	}
	t.Logf("handler peak per run: p10 %d, p50 %d, p90 %d, max %d; at 128: %d runs", peaks[q(.1)], peaks[q(.5)], peaks[q(.9)], peaks[len(peaks)-1], at128)
	t.Logf("refusals: %d runs with any, %d in all; per run p50 %d, p90 %d, max %d", seedsRefused, total, refusals[q(.5)], refusals[q(.9)], refusals[len(refusals)-1])
	var most []int64
	for _, r := range rep.Results {
		most = append(most, r.ProgressMax["most push-pull refusals at one node"])
	}
	slices.Sort(most)
	t.Logf("most refusals at one node per run: p50 %d, p90 %d, max %d", most[q(.5)], most[q(.9)], most[len(most)-1])
}

// TestDSTTCPTransport (A11): every node on the TCP-only transport, under
// crashes, partitions and network faults.
func TestDSTTCPTransport(t *testing.T) {
	spec := quick
	spec.tcpOnly = true
	sweep(t, quickOpts(fault.Enable("host.power-loss", "process.kill", "link.cut", "host.pause", "points.latency").Enable(faults.Network...)), spec)
}

// TestDSTKeys (A8): a key rollout in every seed (rotate where encryption
// is drawn on, enable where off), under crashes, partitions and network
// faults; then the intruder (C22).
func TestDSTKeys(t *testing.T) {
	spec := quick
	spec.keys = true
	sweep(t, quickOpts(fault.Enable("host.power-loss", "process.kill", "link.cut", "points.latency").Enable(faults.Network...)), spec)
}

// Verifies: N2's other form (round 3, join flood): an observer holding a
// restarted node's earlier alive (its meta) at the current process's
// incarnation is counted, with push-pull off (seed 37), and with it on
// while the node hasn't merged that observer's state since the entry
// last changed (seed 78).
// Fails if: a replay fails C5 as built, or passes with its counting off
// (harness-no-n2-meta-mask, harness-no-n2-pair-mask), which would mean it
// no longer reaches the case.
func TestN2MetaMasks(t *testing.T) {
	spec := quick
	spec.large, spec.mass, spec.joinFlood = true, true, true
	for _, c := range []struct {
		seed     uint64
		extra    string
		wantFail bool
	}{{37, "", false}, {37, "harness-no-n2-meta-mask", true}, {78, "", false}, {78, "harness-no-n2-pair-mask", true}} {
		sw := strings.Join(combinedFixes, ",")
		if c.extra != "" {
			sw += "," + c.extra
		}
		restore := setSwitches(sw)
		o := quickOpts(fault.Enable("process.kill", "link.cut", "host.lose", "host.mass-restart", "points.latency").Set("host.mass-restart", fault.Level(1, 1)))
		r := dsttest.RunPath(dsttest.Path{Seed: c.seed}, o, setup(o, spec), nil)
		restore()
		failed := r.Err != nil && checkOf(r.Err) == "C5"
		if failed != c.wantFail || r.Err != nil && !failed {
			t.Errorf("seed %d +%q: C5 failed %v, want %v (err: %.300v)", c.seed, c.extra, failed, c.wantFail, r.Err)
		}
	}
}

// Verifies: N6's fix on the creation path (round 3, the join flood's
// guided path 88/@321390:1038224948625977791): with it off, node14's
// refutation, an alive no gossip packet holds, spreads by push-pull alone
// and hasn't reached the cluster by the end (C19); with it on, Create
// refuses the oversized meta, the harness goes on with small meta, and the
// run passes.
// Fails if: the path passes with the creation half off
// (upstream-meta-fits-packet-create: it no longer reaches the case), or
// fails with it on.
func TestN6CreatePath(t *testing.T) {
	spec := quick
	spec.large, spec.mass, spec.joinFlood = true, true, true
	p, err := dsttest.ParsePath("88/@321390:1038224948625977791")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		extra    string
		wantFail bool
	}{{"upstream-meta-fits-packet-create", true}, {"", false}} {
		sw := strings.Join(combinedFixes, ",")
		if c.extra != "" {
			sw += "," + c.extra
		}
		restore := setSwitches(sw)
		o := quickOpts(fault.Enable("process.kill", "link.cut", "host.lose", "host.mass-restart", "points.latency").Set("host.mass-restart", fault.Level(1, 1)))
		r := dsttest.RunPath(p, o, setup(o, spec), nil)
		restore()
		failed := r.Err != nil && checkOf(r.Err) == "C19"
		if failed != c.wantFail || r.Err != nil && !failed {
			t.Errorf("+%q: C19 failed %v, want %v (err: %.300v)", c.extra, failed, c.wantFail, r.Err)
		}
	}
}
