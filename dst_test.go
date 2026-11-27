package memberlist

// The sweeps (DST.md 9). Each seed draws a cluster (dst_cluster_test.go).

import (
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dsttest"
)

// sweep runs spec under faults with the common checks.
func sweep(t *testing.T, o dsttest.Options, spec clusterSpec) {
	t.Helper()
	dsttest.Run(t, o, func(h *dsttest.Harness) {
		c := newCluster(h, spec)
		c.checkConvergence(h)
		h.Expect("node joined at boot", "cluster converged")
	})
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
