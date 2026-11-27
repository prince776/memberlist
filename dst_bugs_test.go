//go:build dstbugs

package memberlist

// Each check must fail on a bug planted for it (DST.md 6), before any
// sweep counts as a baseline. Run with -tags dstbugs.

import (
	"os"
	"strings"
	"testing"

	"github.com/prince776/go-dst-kit/dsttest"
)

// TestDSTChecksCatchBugs: with each planted bug switched on, the sweep
// fails, and the first failure is the check meant for that bug.
// Fails if: a planted bug goes uncaught in its seeds, or is caught by
// another check first (the correct build passes the same sweeps, in
// dst_test.go).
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
		{"join-on-suspect", "C9:", everything},
	} {
		t.Run(c.bug, func(t *testing.T) {
			os.Setenv("DSTBUG", c.bug)
			activeBug = c.bug
			defer func() { activeBug = ""; os.Unsetenv("DSTBUG") }()
			o := quickOpts(c.faults)
			o.DeterminismChecks = -1
			rep := dsttest.Sweep(o, func(h *dsttest.Harness) {
				cl := newCluster(h, quick)
				cl.checkConvergence(h)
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
