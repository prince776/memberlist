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
				ghosts := 0 // runs that counted #312's mechanism after a detection (C19, one cycle)
				for _, r := range rep.Results {
					for k, v := range r.Coverage {
						if v > 0 && strings.HasPrefix(k, "#312's mechanism") {
							ghosts++
							break
						}
					}
				}
				t.Logf("%s, first seed %d, %s: %d runs (%d forks, %d struck), %d failed, %d abstract states, %d with #312's mechanism after a detection, progress %v, %v",
					cell, first, arm, rep.Runs, forks, strikes, len(rep.Failed), rep.States, ghosts, rep.Progress, time.Since(start).Round(time.Second))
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

// replayGuidedFind replays one of the guided control's paths with every
// fix on, plus the switch extra, and reports whether check failed.
func replayGuidedFind(t *testing.T, path, extra, check string) bool {
	t.Helper()
	p, err := dsttest.ParsePath(path)
	if err != nil {
		t.Fatal(err)
	}
	sw := strings.Join(combinedFixes, ",")
	if extra != "" {
		sw += "," + extra
	}
	defer setSwitches(sw)()
	combinedLarge = combinedHuntLarge
	defer func() { combinedLarge = 0 }()
	o := combinedOpts()
	r := dsttest.RunPath(p, o, combinedSetup(o), nil)
	if r.Err != nil && checkOf(r.Err) != check {
		t.Errorf("%s +%q: failed another check: %v", path, extra, r.Err)
	}
	return r.Err != nil && checkOf(r.Err) == check
}

// Verifies: C19's premise counts a detection only at the lost process's
// own last incarnation or above, so an alive at a higher incarnation
// still in flight when every process held the node dead at a lower one,
// taken and passed on as memberlist's rules say, is no revival (round 3's
// guided control: every process held 10.0.0.4 dead at 4, its last
// refutation was at 6).
// Fails if: the replay fails C19 with the premise as built, or passes with
// the premise before round 3 (harness-c19-any-dead), which would mean the
// path no longer reaches the situation.
func TestC19DetectionAtLostIncarnation(t *testing.T) {
	const path = "556/@102072:4986668350477282450!"
	if replayGuidedFind(t, path, "", "C19") {
		t.Error("C19 fails with the premise as built")
	}
	if !replayGuidedFind(t, path, "harness-c19-any-dead", "C19") {
		t.Error("C19 passes with the old premise: the path no longer reaches the situation")
	}
}

// Verifies: C8's envelope over the run counts the links and machines of
// every address a node ran at, not only its last (round 3's guided
// control: node3's links from 10.0.0.3 were 126-136ms slow, and it ended
// at 10.0.0.1, so a model of the last addresses expected no false death).
// Fails if: the replay fails C8 as built, or passes with the model of the
// last addresses only (harness-c8-current-links).
func TestC8LinksOfMovedNode(t *testing.T) {
	const path = "10/@60:2612478754707301304!"
	if replayGuidedFind(t, path, "", "C8") {
		t.Error("C8 fails with every address's links counted")
	}
	if !replayGuidedFind(t, path, "harness-c8-current-links", "C8") {
		t.Error("C8 passes with the last addresses only: the path no longer reaches the situation")
	}
}

// Verifies: a process that reaped a detected loss and learns it alive
// again from a third party (#312's mechanism) is counted for one cycle,
// and C19 fails if any process still holds the ghost after it (#312's
// persistence; round 3's guided control 3, where node1 learned node5
// from node3, and the last process forgot it at 14.6s).
// Fails if: the replay fails C19 as built (the cycle isn't allowed); or
// passes with the revival not counted (harness-c19-no-cycle), so the path
// no longer reaches it; or passes with a zero-length cycle
// (harness-c19-cycle-zero), so a ghost held past the bound isn't caught.
func TestC19ChainedRevivalOneCycle(t *testing.T) {
	const path = "55/@8126:909192587830676872/@8554:4038506506134449876"
	if replayGuidedFind(t, path, "", "C19") {
		t.Error("C19 fails as built: the cycle isn't allowed")
	}
	if !replayGuidedFind(t, path, "harness-c19-no-cycle", "C19") {
		t.Error("C19 passes with the revival not counted: the path no longer reaches it")
	}
	if !replayGuidedFind(t, path, "harness-c19-cycle-zero", "C19") {
		t.Error("C19 passes with a zero-length cycle: a ghost held past the bound isn't caught")
	}
}

// Verifies: C5's mutual-split exemption (S5, no agent) also holds for a
// split that formed after C5 converged, at C19's end check (round 3's
// hunt seed 753: a suspicion of node2's earlier process timed out against
// its current one at the same incarnation, N2; the dead missed node2, and
// the others reaped it).
// Fails if: the seed fails C19 as built, or passes with the end check's
// exemption off (harness-no-end-split).
func TestC19EndMutualSplit(t *testing.T) {
	if replayGuidedFind(t, "753", "", "C19") {
		t.Error("C19 fails with the exemption")
	}
	if !replayGuidedFind(t, "753", "harness-no-end-split", "C19") {
		t.Error("C19 passes without the exemption: the seed no longer reaches the split")
	}
}
