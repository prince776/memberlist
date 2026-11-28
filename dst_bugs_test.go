//go:build dstbugs

package memberlist

// Each check must fail on a bug planted for it (DST.md 6), before any
// sweep counts as a baseline. Run with -tags dstbugs.

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// TestDSTChecksCatchBugs: with each planted bug switched on, the sweep
// fails, and the first failure is the check meant for that bug.
// Fails if: a planted bug goes uncaught in its seeds, or is caught by
// another check first (the correct build passes the same sweeps, in
// dst_test.go).
// fixes are the candidate fixes for confirmed upstream bugs (DST.md 7).
const fixes = "fix-random-seq,fix-node-state,fix-merge-refusal,fix-fallback-deadline,fix-join-after-leave"

func TestDSTChecksCatchBugs(t *testing.T) {
	foreign := quick
	foreign.foreign = true
	mass := quick
	mass.mass = true
	massFaults := dsttest.Faults{MassRestart: true, Kill: true}
	moving := quick
	moving.moving = true
	movingFaults := dsttest.Faults{Crash: true, Kill: true, Partition: true, Network: true}
	everything := dsttest.Faults{Crash: true, Kill: true, Partition: true, Network: true, Pause: true, Gray: true}
	for _, c := range []struct {
		bug, check string
		faults     dsttest.Faults
		spec       clusterSpec
		seeds      int // 0: the quick tier's
	}{
		{"alive-equal-inc", "C1:", everything, quick, 0},
		{"suspect-self", "C2:", everything, quick, 0},
		{"refute-no-bump", "C3:", everything, quick, 0},
		{"pushpull-skips-new", "C5:", everything, quick, 0},
		{"dead-as-left", "C4:", everything, quick, 0},
		{"confirm-stops-timer", "C6:", dsttest.Faults{Loss: true}, quick, 0},
		{"pushpull-revives-dead", "C19:", dsttest.Faults{Loss: true}, quick, 0},
		{"late-silent-suspicion", "C19:", dsttest.Faults{}, quick, 0},
		// Stale deaths are rare in the quick tier: more seeds.
		{"merge-ignores-dead-self", "C18:", massFaults, mass, 100},
		{"meta-truncated", "C5:", dsttest.Faults{Crash: true, Kill: true}, quick, 0},
		{"reclaim-ignores-state", "C23:", movingFaults, moving, 0},
		{"suspicion-early", "C7:", everything, quick, 0},
		// Its false deaths go on in recovery too, so C19 (still converged
		// at the end) catches some seeds first.
		{"false-deaths", "C8:|C19:", dsttest.Faults{Network: true}, quick, 0},
		{"join-on-suspect", "C9:", everything, quick, 0},
		{"merge-bumps-inc", "C10:", everything, quick, 0},
		{"pushpull-no-userstate", "C11:", everything, quick, 0},
		{"leave-stale-inc", "C12:", everything, quick, 0},
		{"update-stale-inc", "C13:", everything, quick, 0},
		{"reliable-drops-tail", "C14:", everything, quick, 0},
		{"ack-any-seq", "C15:", everything, quick, 0},
		// Upstream's behaviour under a check only the fix satisfies.
		{"upstream-node-state", "C21:", everything, quick, 0},
		{"upstream-merge-refusal", "C16:", everything, foreign, 0},
		{"join-counts-failures", "C16:", everything, foreign, 0},
		{"merge-ignores-refusal", "C5:", everything, foreign, 0},
		{"upstream-fallback-deadline", "C17:", everything, quick, 0},
		{"upstream-join-after-leave", "C20:", everything, quick, 0},
	} {
		t.Run(c.bug, func(t *testing.T) {
			// With the candidate fixes on, so known upstream bugs (DST.md 7)
			// don't trip a check before the planted one does.
			on := c.bug + "," + fixes
			os.Setenv("DSTBUG", on)
			activeBug = on
			defer func() { activeBug = ""; os.Unsetenv("DSTBUG") }()
			o := quickOpts(c.faults)
			if c.seeds > 0 {
				o.Seeds = c.seeds
			}
			o.DeterminismChecks = -1
			rep := dsttest.Sweep(o, func(h *dsttest.Harness) {
				cl := newCluster(h, c.spec)
				cl.runFor = o.FaultPhase + o.RecoveryPhase
				cl.checkConvergence(h)
				if o.Faults.Loss {
					cl.checkCompleteness(h, true)
				}
				h.Final("C14: reliable messages delivered", func(*dst.World) error { return cl.checkDelivery(h) })
				h.Final("C8: strict accuracy inside the envelope", cl.checkAccuracy)
				h.Final("C19: still converged at the end", cl.checkStillConverged)
			})
			if len(rep.Failed) == 0 {
				t.Fatalf("%s not caught in %d seeds", c.bug, rep.Runs)
			}
			err := rep.Failed[0].Err.Error()
			if !slices.ContainsFunc(strings.Split(c.check, "|"), func(ch string) bool { return strings.Contains(err, ch) }) {
				t.Fatalf("%s caught by the wrong check (want %s): seed %d: %s", c.bug, c.check, rep.Failed[0].Seed, err)
			}
			t.Logf("%s caught by %s: %d of %d seeds, first seed %d: %.200s", c.bug, c.check, len(rep.Failed), rep.Runs, rep.Failed[0].Seed, rep.Failed[0].Err)
		})
	}
}
