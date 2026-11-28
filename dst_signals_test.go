//go:build dstbugs

package memberlist

// Round 3's signals for guided exploration (go-dst-kit's
// docs/guided-exploration.md): what a fork can start from. None of them
// schedules anything (no goroutine, no World call), so a seed runs as it
// did without them.
//   - memberlist's log templates at INFO and above as markers, the node's
//     own name kept apart from others' ("from: SELF" is a merge's suspicion
//     of the receiver itself);
//   - #311's progress quantity: the longest a running process has held a
//     running node's current process dead;
//   - an abstract state: how many running processes hold some member
//     suspect, dead, or not at all, each capped.
// #259's quantity, the push-pull handlers at one node, is round 2's (R4).

import (
	"bytes"
	"hash/fnv"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dsttest"
)

var (
	logLevel = regexp.MustCompile(`^\S+ \[(INFO|WARN|ERR)\] (.*)$`)
	logIP    = regexp.MustCompile(`\d+\.\d+\.\d+\.\d+(:\d+)?`)
	logNode  = regexp.MustCompile(`\b(dc\d+-)?node\d+\b`)
	logBytes = regexp.MustCompile(`\[N( N)*\]`)
	logNum   = regexp.MustCompile(`\d+(\.\d+)?(ns|µs|ms|s|m|h)?`)
)

// logTemplate is a log line's template: levels below INFO dropped (""),
// the node's own name as SELF, other names as NODE, addresses as ADDR,
// numbers as N.
func logTemplate(self string, line []byte) string {
	m := logLevel.FindSubmatch(bytesTrim(line))
	if m == nil {
		return ""
	}
	msg := string(m[2])
	name := func(as string) func(string) string {
		return func(v string) string {
			if v == self {
				return "SELF"
			}
			return as
		}
	}
	msg = logIP.ReplaceAllStringFunc(msg, name("ADDR"))
	msg = logNode.ReplaceAllStringFunc(msg, name("NODE"))
	msg = logNum.ReplaceAllString(msg, "N")
	msg = logBytes.ReplaceAllString(msg, "[bytes]") // a meta's or version's bytes
	if len(msg) > 120 {
		msg = msg[:120]
	}
	return "log: " + string(m[1]) + " " + msg
}

func bytesTrim(b []byte) []byte { return bytes.TrimRight(b, "\n") }

// signals registers round 3's signals.
func (c *cluster) signals(h *dsttest.Harness) {
	c.k.logMark = func(self string, line []byte) {
		if t := logTemplate(self, line); t != "" {
			h.Sometimes(t)
		}
	}
	// Both quantities read every process's member map, so they're
	// computed at most every 10ms of simulated time and cached.
	const every = 10 * time.Millisecond
	var at time.Duration = -every
	var stale int64
	var state uint64
	refresh := func() {
		if e := h.Elapsed(); e-at >= every {
			at = e
			stale, state = c.signalsNow(c.start.Add(e))
		}
	}
	h.Progress("#311: longest a stale death was held (ms)", func() int64 { refresh(); return stale })
	h.State(func() uint64 { refresh(); return state })
}

// signalsNow is the longest stale death held now (ms), and the abstract
// state.
func (c *cluster) signalsNow(now time.Time) (int64, uint64) {
	up := c.running()
	var longest time.Duration
	var holdSuspect, holdDead, missing int
	for _, o := range up {
		sus, dead, miss := false, false, false
		for _, x := range up {
			if o == x || !c.together(o, x) {
				continue
			}
			st, ok := o.ml.nodeMap[x.name]
			switch {
			case !ok:
				miss = true
			case st.State == StateSuspect:
				sus = true
			case st.State == StateDead || st.State == StateLeft:
				dead = true
				if st.State == StateDead && x.started.Before(st.StateChange) {
					longest = max(longest, now.Sub(st.StateChange))
				}
			}
		}
		holdSuspect += b2i(sus)
		holdDead += b2i(dead)
		missing += b2i(miss)
	}
	f := fnv.New64a()
	capped := func(v int) byte { return byte(min(v, 3)) }
	f.Write([]byte{capped(len(c.nodes) - len(up)), capped(holdSuspect), capped(holdDead), capped(missing)})
	return longest.Milliseconds(), f.Sum64()
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// TestDSTSignals sweeps the hunt's mix with every fix on
// (DST_SIGNALS_SEEDS, default 100) and reports how often each signal
// fires: the share of seeds per marker, the abstract states and how many
// seeds reached each, and each progress quantity's per-seed peaks. A
// signal fired in every seed steers nothing; a few percent is the aim.
func TestDSTSignals(t *testing.T) {
	n, err := strconv.Atoi(os.Getenv("DST_SIGNALS_SEEDS"))
	if err != nil {
		t.Skip("DST_SIGNALS_SEEDS=N to run")
	}
	defer setSwitches(strings.Join(combinedFixes, ","))()
	combinedLarge = combinedHuntLarge
	defer func() { combinedLarge = 0 }()
	o := combinedOpts()
	o.Seeds, o.KeepGoing, o.DeterminismChecks = n, true, -1
	rep := dsttest.Sweep(o, combinedSetup(o))
	seedsWith := map[string]int{}
	states := map[uint64]int{}
	peaks := map[string][]int64{}
	for _, r := range rep.Results {
		for k, v := range r.Coverage {
			if v > 0 {
				seedsWith[k]++
			}
		}
		for s := range r.FirstStates {
			states[s]++
		}
		for k, v := range r.ProgressMax {
			peaks[k] = append(peaks[k], v)
		}
	}
	t.Logf("%d seeds, %d failed", rep.Runs, len(rep.Failed))
	names := slices.Sorted(maps.Keys(seedsWith))
	slices.SortStableFunc(names, func(a, b string) int { return seedsWith[a] - seedsWith[b] })
	bands := map[string]int{}
	for _, k := range names {
		pct := 100 * seedsWith[k] / rep.Runs
		band := "under 1%"
		switch {
		case pct >= 100:
			band = "all"
		case pct >= 50:
			band = "50-99%"
		case pct >= 10:
			band = "10-49%"
		case pct >= 1:
			band = "1-9%"
		}
		bands[band]++
		if strings.HasPrefix(k, "log: ") || os.Getenv("DST_SIGNALS_ALL") != "" {
			t.Logf("  %4d seeds  %s", seedsWith[k], k)
		}
	}
	t.Logf("markers by share of seeds: %v", bands)
	var per []int
	for _, v := range states {
		per = append(per, v)
	}
	slices.Sort(per)
	t.Logf("abstract states: %d; seeds per state: %v", len(states), per)
	for k, v := range peaks {
		slices.Sort(v)
		q := func(f float64) int64 { return v[min(len(v)-1, int(f*float64(len(v))))] }
		t.Logf("progress %q per seed: p50 %d, p90 %d, p99 %d, max %d", k, q(.5), q(.9), q(.99), v[len(v)-1])
	}
}

// Verifies: a log line's template keeps the node's own name apart (SELF),
// names others and addresses generically, drops numbers and byte lists,
// and drops DEBUG lines.
// Fails if: two lines that differ only in names, addresses, numbers or a
// meta's bytes get two templates, or the receiver's own name is lost.
func TestLogTemplate(t *testing.T) {
	for _, c := range []struct{ self, line, want string }{
		{"node4", "node4 [WARN] memberlist: Refuting a suspect message (from: node4)\n", "log: WARN memberlist: Refuting a suspect message (from: SELF)"},
		{"node4", "node4 [WARN] memberlist: Refuting a suspect message (from: node14)", "log: WARN memberlist: Refuting a suspect message (from: NODE)"},
		{"dc2-node1", "dc2-node1 [ERR] memberlist: Refused push/pull merge: dc1-node3 is of another datacenter from=10.0.3.1:7946", "log: ERR memberlist: Refused push/pull merge: NODE is of another datacenter from=ADDR"},
		{"10.0.0.2", "10.0.0.2 [INFO] memberlist: Marking 10.0.0.2 as failed, suspect timeout reached (3 peer confirmations)", "log: INFO memberlist: Marking SELF as failed, suspect timeout reached (N peer confirmations)"},
		{"node1", "node1 [WARN] memberlist: Refuting an alive message for 'node1' (10.0.0.1:7946) meta:([1 2 3] VS [4 5]), vsn:([1 5 2 0 0 0] VS [1 5 2 0 0 0])", "log: WARN memberlist: Refuting an alive message for 'SELF' (ADDR) meta:([bytes] VS [bytes]), vsn:([bytes] VS [bytes])"},
		{"node1", "node1 [DEBUG] memberlist: Stream connection from=10.0.0.2:4000", ""},
	} {
		if got := logTemplate(c.self, []byte(c.line)); got != c.want {
			t.Errorf("logTemplate(%q, %q) = %q, want %q", c.self, c.line, got, c.want)
		}
	}
}
