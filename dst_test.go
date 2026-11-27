package memberlist

// The sweeps (DST.md 9). Each seed draws a cluster (dst_cluster_test.go).

import (
	"os"
	"testing"

	"github.com/prince776/go-dst-kit/dst"
	"time"

	"github.com/prince776/go-dst-kit/dsttest"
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
		c.runFor = o.FaultPhase + o.RecoveryPhase
		c.checkConvergence(h)
		h.Final("C14: reliable messages delivered", func(*dst.World) error { return c.checkDelivery(h) })
		h.Final("C8: strict accuracy inside the envelope", c.checkAccuracy)
		h.Expect("node joined at boot", "cluster converged", "user state converged", "probe completed", "message delivered", "node left and shut down")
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
		f    dsttest.Faults
	}{
		{"Network", dsttest.Faults{Network: true}},
		{"Gray", dsttest.Faults{Gray: true}},
		{"Everything", dsttest.Faults{Crash: true, Kill: true, Partition: true, Network: true, Pause: true, Gray: true}},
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

func quickOpts(f dsttest.Faults) dsttest.Options {
	return dsttest.Options{Seeds: 20, Faults: f, FaultPhase: 10 * time.Second, RecoveryPhase: 60 * time.Second}
}

// TestDSTSmoke: scheduling only.
func TestDSTSmoke(t *testing.T) { sweep(t, quickOpts(dsttest.Faults{}), quick) }

// TestDSTCrashes: crashes and kills, each process restarting empty.
func TestDSTCrashes(t *testing.T) {
	sweep(t, quickOpts(dsttest.Faults{Crash: true, Kill: true}), quick)
}

// TestDSTPartitions: partitions, symmetric and one way.
func TestDSTPartitions(t *testing.T) { sweep(t, quickOpts(dsttest.Faults{Partition: true}), quick) }

// TestDSTNetwork: datagram loss and duplication, resets, latency spikes.
func TestDSTNetwork(t *testing.T) { sweep(t, quickOpts(dsttest.Faults{Network: true}), quick) }

// TestDSTPauses: machines paused (GC, VM stalls) up to 2s.
func TestDSTPauses(t *testing.T) { sweep(t, quickOpts(dsttest.Faults{Pause: true}), quick) }

// TestDSTGray: slow and lossy links, UDP blackholes, slow machines.
func TestDSTGray(t *testing.T) { sweep(t, quickOpts(dsttest.Faults{Gray: true}), quick) }

// TestDSTEverything: every class memberlist's contract covers.
func TestDSTEverything(t *testing.T) {
	sweep(t, quickOpts(dsttest.Faults{Crash: true, Kill: true, Partition: true, Network: true, Pause: true, Gray: true}), quick)
}
