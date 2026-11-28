//go:build dstbugs

package memberlist

// Round 3: guided exploration (dsttest.Explore) against plain sweeps on
// the combined sweep's setup, under go-dst-kit's
// docs/guided-exploration.md.
//
// TestDSTGuided runs, for each cell of DST_GUIDED_CELLS (the combined
// sweep's cell names: none, a plant, or fix-off:F), each first seed of
// DST_GUIDED_FIRSTS (default 1) and each arm (plain, guided; DST_GUIDED_ARMS
// narrows), a budget of DST_GUIDED_RUNS runs (default 1000).
//   - With DST_GUIDED_KEEPGOING unset a run stops at its first failure: the
//     measure is runs to the first find.
//   - Every find is replayed with its bug off (a plant off; for fix-off:F,
//     the fix on), and must pass: a find that also fails without the bug
//     isn't the bug's.
//   - Each find is named as a fresh seed or a fork, struck or not, and by
//     the feature it was forked from (Result.Via).
//   - Each arm reports its progress quantities' highest values (#259's
//     push-pull handlers, #311's longest-held stale death).
// The cell "none" uses the hunt's mix (a twentieth of the seeds large);
// the plant cells the cells' (none large), as in TestDSTCombined.

import (
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dsttest"
)

func TestDSTGuided(t *testing.T) {
	cellsEnv := os.Getenv("DST_GUIDED_CELLS")
	if cellsEnv == "" {
		t.Skip("DST_GUIDED_CELLS=none,<plant>,fix-off:<fix> to run")
	}
	defer setSwitches("")()
	defer func() { combinedLarge = 0 }()
	runs := 1000
	if v, err := strconv.Atoi(os.Getenv("DST_GUIDED_RUNS")); err == nil && v > 0 {
		runs = v
	}
	firsts := []uint64{1}
	if v := os.Getenv("DST_GUIDED_FIRSTS"); v != "" {
		firsts = firsts[:0]
		for _, s := range strings.Split(v, ",") {
			f, err := strconv.ParseUint(s, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			firsts = append(firsts, f)
		}
	}
	arms := []string{"plain", "guided"}
	if v := os.Getenv("DST_GUIDED_ARMS"); v != "" {
		arms = strings.Split(v, ",")
	}
	keepGoing := os.Getenv("DST_GUIDED_KEEPGOING") != ""
	for _, cell := range strings.Split(cellsEnv, ",") {
		on := combinedSwitches(cell)
		off := combinedSwitches("none") // the bug off: a plant off, or the fix on
		large := 0
		if cell == "none" {
			large = combinedHuntLarge
		}
		for _, first := range firsts {
			for _, arm := range arms {
				setSwitches(on)
				combinedLarge = large
				o := combinedOpts()
				o.FirstSeed, o.Seeds, o.Explore = first, runs, runs
				o.KeepGoing, o.DeterminismChecks = keepGoing, -1
				start := time.Now()
				var rep dsttest.Report
				if arm == "plain" {
					rep = dsttest.Sweep(o, combinedSetup(o))
				} else {
					rep = dsttest.Explore(o, combinedSetup(o))
				}
				forks, strikes := 0, 0
				for _, r := range rep.Results {
					if k := len(r.Path.Forks); k > 0 {
						forks++
						if r.Path.Forks[k-1].Strike {
							strikes++
						}
					}
				}
				t.Logf("%s, first seed %d, %s: %d runs (%d forks, %d struck), %d failed, %d abstract states, progress %v, %v",
					cell, first, arm, rep.Runs, forks, strikes, len(rep.Failed), rep.States, rep.Progress, time.Since(start).Round(time.Second))
				for i, r := range rep.Results {
					if r.Err == nil {
						continue
					}
					kind := "fresh seed"
					if k := len(r.Path.Forks); k > 0 {
						kind = "fork"
						if r.Path.Forks[k-1].Strike {
							kind = "struck fork"
						}
						kind += " via " + strconv.Quote(r.Via)
					}
					setSwitches(off)
					rp := dsttest.RunPath(r.Path, o, combinedSetup(o), nil)
					setSwitches(on)
					without := "passes without the bug"
					if rp.Err != nil {
						without = "FAILS WITHOUT THE BUG: " + truncate(rp.Err.Error(), 200)
					}
					t.Logf("  find at run %d: path %v, %s; %s; %s", i+1, r.Path, kind, truncate(combinedWhy(r.Err), 60), without)
					t.Logf("    %s", truncate(r.Err.Error(), 300))
				}
			}
		}
	}
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

// Verifies: C19's premise counts a detection only at the lost process's
// own last incarnation or above, so an alive at a higher incarnation
// still in flight when every process held the node dead at a lower one,
// taken and passed on as memberlist's rules say, is no revival (round 3's
// guided control: path 556/@102072:4986668350477282450!, every process
// held 10.0.0.4 dead at 4, its last refutation was at 6).
// Fails if: the replay fails C19 with the premise as built, or passes with
// the premise before round 3 (harness-c19-any-dead), which would mean the
// path no longer reaches the situation.
func TestC19DetectionAtLostIncarnation(t *testing.T) {
	p, err := dsttest.ParsePath("556/@102072:4986668350477282450!")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { combinedLarge = 0 }()
	for _, c := range []struct {
		extra    string
		wantFail bool
	}{{"", false}, {"harness-c19-any-dead", true}} {
		sw := strings.Join(combinedFixes, ",")
		if c.extra != "" {
			sw += "," + c.extra
		}
		restore := setSwitches(sw)
		combinedLarge = combinedHuntLarge
		o := combinedOpts()
		r := dsttest.RunPath(p, o, combinedSetup(o), nil)
		restore()
		failed := r.Err != nil && checkOf(r.Err) == "C19"
		if failed != c.wantFail {
			t.Errorf("switches +%q: C19 failed %v, want %v (err: %v)", c.extra, failed, c.wantFail, r.Err)
		}
	}
}
