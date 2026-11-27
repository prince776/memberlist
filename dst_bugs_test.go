//go:build dstbugs

package memberlist

// Each check must fail on a bug planted for it (DST.md 6), before any
// sweep counts as a baseline. Run with -tags dstbugs.

import (
	"os"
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
const fixes = "fix-random-seq"

func TestDSTChecksCatchBugs(t *testing.T) {
	everything := dsttest.Faults{Crash: true, Kill: true, Partition: true, Network: true, Pause: true, Gray: true}
	for _, c := range []struct {
		bug, check string
		faults     dsttest.Faults
	}{
		{"alive-equal-inc", "C1:", everything},
		{"suspect-self", "C2:", everything},
		{"refute-no-bump", "C3:", everything},
		{"pushpull-skips-new", "C5:", everything},
		{"dead-as-left", "C4:", everything},
		{"confirm-stops-timer", "C6:", dsttest.Faults{Loss: true}},
		{"suspicion-early", "C7:", everything},
		{"false-deaths", "C8:", dsttest.Faults{Network: true}},
		{"join-on-suspect", "C9:", everything},
		{"merge-bumps-inc", "C10:", everything},
		{"pushpull-no-userstate", "C11:", everything},
		{"leave-stale-inc", "C12:", everything},
		{"update-stale-inc", "C13:", everything},
		{"reliable-drops-tail", "C14:", everything},
		{"ack-any-seq", "C15:", everything},
	} {
		t.Run(c.bug, func(t *testing.T) {
			// With the candidate fixes on, so known upstream bugs (DST.md 7)
			// don't trip a check before the planted one does.
			on := c.bug + "," + fixes
			os.Setenv("DSTBUG", on)
			activeBug = on
			defer func() { activeBug = ""; os.Unsetenv("DSTBUG") }()
			o := quickOpts(c.faults)
			o.DeterminismChecks = -1
			rep := dsttest.Sweep(o, func(h *dsttest.Harness) {
				cl := newCluster(h, quick)
				cl.runFor = o.FaultPhase + o.RecoveryPhase
				cl.checkConvergence(h)
				if o.Faults.Loss {
					cl.checkCompleteness(h)
				}
				h.Final("C14: reliable messages delivered", func(*dst.World) error { return cl.checkDelivery(h) })
				h.Final("C8: strict accuracy inside the envelope", cl.checkAccuracy)
			})
			if len(rep.Failed) == 0 {
				t.Fatalf("%s not caught in %d seeds", c.bug, rep.Runs)
			}
			if err := rep.Failed[0].Err.Error(); !strings.Contains(err, c.check) {
				t.Fatalf("%s caught by the wrong check (want %s): seed %d: %s", c.bug, c.check, rep.Failed[0].Seed, err)
			}
			t.Logf("%s caught by %s: %d of %d seeds, first seed %d", c.bug, c.check, len(rep.Failed), rep.Runs, rep.Failed[0].Seed)
		})
	}
}
