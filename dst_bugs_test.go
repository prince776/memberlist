//go:build dstbugs

package memberlist

// Each check must fail on a bug planted for it (DST.md 6), before any
// sweep counts as a baseline. Run with -tags dstbugs.

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"
	"github.com/prince776/go-dst-kit/faults"
)

// TestDSTChecksCatchBugs (dsttest.Plants): with no plant the quick tier
// passes; with each planted bug on, the sweep fails, and every failing
// seed fails one of the checks named for that bug (KeepGoing: each seed
// classified, so the counts are real).
// Fails if: a planted bug goes uncaught in its seeds, a failing seed is
// caught by another check, a plant's switch is never reached, or the
// correct build fails.
func TestDSTChecksCatchBugs(t *testing.T) {
	foreign := quick
	foreign.foreign = true
	mass := quick
	mass.mass = true
	massFaults := fault.Enable("process.kill", "host.mass-restart", "points.latency").Set("host.mass-restart", fault.Level(1, 1))
	moving := quick
	moving.moving = true
	movingFaults := fault.Enable("host.power-loss", "process.kill", "link.cut", "points.latency").Enable(faults.Network...)
	keys := quick
	keys.keys = true
	everything := fault.Enable("host.power-loss", "process.kill", "link.cut", "host.pause", "points.latency").Enable(faults.Network...).Enable(faults.Gray...)
	type row struct {
		bug    string
		checks []string
		faults fault.Mix
		spec   clusterSpec
		seeds  int // 0: the quick tier's
	}
	n := func(ks ...check) []string {
		var out []string
		for _, k := range ks {
			out = append(out, checkName[k])
		}
		return out
	}
	// With every candidate fix on (DST.md 7, 18), so known upstream bugs
	// don't trip a check before the planted one does.
	all := []row{
		{"alive-equal-inc", n(C1), everything, quick, 0},
		{"suspect-self", n(C2), everything, quick, 0},
		{"refute-no-bump", n(C3), everything, quick, 0},
		// C18 is C5's diagnosis when the missing node is held dead.
		{"pushpull-skips-new", append(n(C5, C18), finalC19), everything, quick, 0},
		{"dead-as-left", n(C4), everything, quick, 0},
		{"confirm-stops-timer", n(C6), fault.Enable("host.lose"), quick, 0},
		{"pushpull-revives-dead", n(C19), fault.Enable("host.lose"), quick, 0},
		{"late-silent-suspicion", []string{finalC19}, fault.Mix{}, quick, 0},
		// Stale deaths are rare in the quick tier: more seeds. A process
		// that started after everyone held the node dead never learns it
		// at all (push-pull carries a dead, which it ignores for a node it
		// doesn't know): C5 without C18's diagnosis.
		{"merge-ignores-dead-self", append(n(C18, C5), finalC18), massFaults, mass, 100},
		{"meta-truncated", n(C5), fault.Enable("host.power-loss", "process.kill", "points.latency"), quick, 0},
		// A reclaim over a higher incarnation can also move an entry back.
		{"reclaim-ignores-state", n(C23, C1), movingFaults, moving, 0},
		{"suspicion-early", n(C7), everything, quick, 0},
		// Its false deaths go on in recovery too, so the end checks (C19,
		// or C18 when a running node is held dead) catch some seeds.
		{"false-deaths", []string{finalC8, finalC19, finalC18}, fault.Enable(faults.Network...), quick, 0},
		{"join-on-suspect", n(C9), everything, quick, 0},
		// Its bumped incarnations also keep some seeds from converging.
		{"merge-bumps-inc", n(C10, C5), everything, quick, 0},
		{"pushpull-no-userstate", n(C11), everything, quick, 0},
		{"ack-any-seq", n(C15), everything, quick, 0},
		{"fallback-never", n(C25), everything, quick, 0},
		{"reliable-acks-undelivered", []string{finalC14}, everything, quick, 0},
		{"pushpull-handler-leaks", n(C24), everything, quick, 0},
		{"join-counts-failures", n(C16), everything, foreign, 0},
		{"merge-ignores-refusal", n(C5), everything, foreign, 0},
		{"alive-delegate-ignored", n(C26), everything, foreign, 0},
		{"keyring-keeps-removed", n(C22), fault.Enable("host.power-loss", "process.kill", "link.cut", "points.latency").Enable(faults.Network...), keys, 0},
		// Upstream's behaviour under a check only the fix satisfies.
		{"upstream-node-state", n(C21), everything, quick, 0},
		{"upstream-merge-refusal", n(C16), everything, foreign, 0},
		{"upstream-fallback-deadline", n(C17), everything, quick, 0},
		{"upstream-join-after-leave", n(C20), everything, quick, 0},
		{"upstream-join-in-flight", n(C27), everything, quick, 0},
	}
	// Without fix-reliable-ack (reliable-drops-tail is a plant for
	// upstream's path) and fix-retry-self-inc (it re-advertises above a
	// dropped update or leave, masking the two plants).
	partial := []row{
		{"reliable-drops-tail", append(n(C14), finalC14), everything, quick, 0},
		{"leave-stale-inc", n(C12), everything, quick, 0},
		{"update-stale-inc", n(C13), everything, quick, 0},
	}
	base := quickOpts(everything)
	base.DeterminismChecks, base.KeepGoing = -1, true
	plants := func(rows []row) []dsttest.Plant {
		var out []dsttest.Plant
		for _, r := range rows {
			o := quickOpts(r.faults)
			out = append(out, dsttest.Plant{
				Bug: r.bug, Checks: r.checks, Seeds: r.seeds,
				Options: func(op *dsttest.Options) { op.Faults = r.faults },
				Setup:   setup(o, r.spec),
			})
		}
		return out
	}
	for _, g := range []struct {
		name  string
		fixes []string
		rows  []row
	}{
		{"every-fix", combinedFixes, all},
		{"no-ack-no-retry", slices.DeleteFunc(slices.Clone(combinedFixes), func(f string) bool {
			return f == "fix-reliable-ack" || f == "fix-retry-self-inc"
		}), partial},
	} {
		t.Run(g.name, func(t *testing.T) {
			t.Setenv("DSTFIX", strings.Join(g.fixes, ","))
			if v := os.Getenv("DST_PLANTS"); v != "" { // a subset, comma-separated
				g.rows = slices.DeleteFunc(g.rows, func(r row) bool { return !slices.Contains(strings.Split(v, ","), r.bug) })
			}
			if len(g.rows) == 0 {
				t.Skip("no plant of this group in DST_PLANTS")
			}
			dsttest.Plants(t, base, setup(base, quick), plants(g.rows))
		})
	}
}

// TestDSTPlantReplay replays a plant's sweep as an ordinary run, for its
// full errors and -dst.seed=N -dst.v: DST_PLANT=name (its quick-tier
// setup, everything faults; DST_PLANT_FAULTS=loss for the Loss class),
// with every fix on.
func TestDSTPlantReplay(t *testing.T) {
	p := os.Getenv("DST_PLANT")
	if p == "" {
		t.Skip("DST_PLANT=name to run")
	}
	t.Setenv("DSTFIX", strings.Join(combinedFixes, ","))
	t.Setenv("DSTBUG", p)
	f := fault.Enable("host.power-loss", "process.kill", "link.cut", "host.pause", "points.latency").Enable(faults.Network...).Enable(faults.Gray...)
	if os.Getenv("DST_PLANT_FAULTS") == "loss" {
		f = fault.Enable("host.lose")
	}
	o := quickOpts(f)
	o.DeterminismChecks = -1
	dsttest.Run(t, o, setup(o, quick))
}
