//go:build dstbugs

package memberlist

// S1 (DST.md 7): nodeState declares its own State, shadowing Node.State,
// and only the outer one is ever written: every Node memberlist hands out
// says StateAlive (0), a left or failed node's too.

import (
	"log"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// scriptConf is a scripted test's configuration: Local, on the World.
func scriptConf(w *dst.World, name, ip string) *Config {
	c := DefaultLocalConfig()
	c.Name, c.World = name, w
	c.BindAddr, c.AdvertiseAddr, c.BindPort, c.AdvertisePort = ip, ip, dstPort, dstPort
	c.Logger = log.New(logWriter{w: w}, name+" ", 0)
	c.DNSConfigPath = "/nonexistent"
	return c
}

// withBugs runs fn with the switches on (setSwitches).
func withBugs(on string, fn func()) {
	defer setSwitches(on)()
	fn()
}

// setSwitches turns on the comma-separated switches on: each "fix-..."
// in $DSTFIX (dstbugs.Fix), the rest (planted bugs, "upstream-..." and
// "harness-..." switches) in $DSTBUG (dstbugs.Bug). It returns what
// restores both.
func setSwitches(on string) (restore func()) {
	oldBug, hadBug := os.LookupEnv("DSTBUG")
	oldFix, hadFix := os.LookupEnv("DSTFIX")
	env := switchEnv(on)
	os.Setenv("DSTBUG", strings.TrimPrefix(env[0], "DSTBUG="))
	os.Setenv("DSTFIX", strings.TrimPrefix(env[1], "DSTFIX="))
	return func() {
		for _, e := range []struct {
			k, v string
			had  bool
		}{{"DSTBUG", oldBug, hadBug}, {"DSTFIX", oldFix, hadFix}} {
			if e.had {
				os.Setenv(e.k, e.v)
			} else {
				os.Unsetenv(e.k)
			}
		}
	}
}

// switchEnv is on as $DSTBUG and $DSTFIX assignments (setSwitches).
func switchEnv(on string) []string {
	var bugs, fixes []string
	for _, n := range strings.Split(on, ",") {
		switch n = strings.TrimSpace(n); {
		case n == "":
		case strings.HasPrefix(n, "fix-"):
			fixes = append(fixes, n)
		default:
			bugs = append(bugs, n)
		}
	}
	return []string{"DSTBUG=" + strings.Join(bugs, ","), "DSTFIX=" + strings.Join(fixes, ",")}
}

// events is an EventDelegate that hands each event to fn.
type events struct {
	fn func(t NodeEventType, n *Node)
}

func (e events) NotifyJoin(n *Node)   { e.fn(NodeJoin, n) }
func (e events) NotifyLeave(n *Node)  { e.fn(NodeLeave, n) }
func (e events) NotifyUpdate(n *Node) { e.fn(NodeUpdate, n) }

// TestNodeStateInEvents: b leaves gracefully and c's machine is killed;
// a's NotifyLeave for each must say StateLeft and StateDead, and a's
// Members() must say StateAlive for the others before that. Upstream
// says StateAlive for both leaves; with fix-node-state each says its
// state.
// Fails if: the bug doesn't reproduce without the fix (a NotifyLeave
// says anything but StateAlive), or the fix doesn't remove it.
func TestNodeStateInEvents(t *testing.T) {
	run := func() (left, dead NodeStateType, members []NodeStateType) {
		rep := dsttest.Sweep(s1Opts, func(h *dsttest.Harness) {
			left, dead = 99, 99 // each seed afresh
			nodeStates(h, &left, &dead, &members)
		})
		if !rep.OK() {
			t.Fatalf("%v", rep.Failed[0].Err)
		}
		return
	}
	left, dead, members := run()
	if left != StateAlive || dead != StateAlive {
		t.Errorf("upstream: a's NotifyLeave said %s for b (left) and %s for c (dead); want alive for both (S1)", left.metricsString(), dead.metricsString())
	}
	withBugs("fix-node-state", func() { left, dead, members = run() })
	if left != StateLeft || dead != StateDead {
		t.Errorf("with fix-node-state: a's NotifyLeave said %s for b and %s for c; want left and dead", left.metricsString(), dead.metricsString())
	}
	for _, s := range members {
		if s != StateAlive {
			t.Errorf("with fix-node-state: Members() of a converged cluster said %s", s.metricsString())
		}
	}
}

var s1Opts = dsttest.Options{Seeds: 5, FaultPhase: time.Second, RecoveryPhase: 30 * time.Second, DeterminismChecks: -1, Parallel: 1}

// nodeStates is the scenario: it records the states a's events and
// Members() report.
func nodeStates(h *dsttest.Harness, left, dead *NodeStateType, members *[]NodeStateType) {
	var ma, mb *Memberlist
	upB, upC := false, false
	h.Machine("10.0.0.1", func(w *dst.World) {
		conf := scriptConf(w, "a", "10.0.0.1")
		conf.Events = events{func(t NodeEventType, n *Node) {
			if t == NodeLeave && n.Name == "b" {
				*left = n.State
			}
			if t == NodeLeave && n.Name == "c" {
				*dead = n.State
			}
		}}
		var err error
		if ma, err = Create(conf); err != nil {
			h.Fail(err)
		}
	}, dsttest.NeverCrash)
	h.Machine("10.0.0.2", func(w *dst.World) {
		var err error
		if mb, err = Create(scriptConf(w, "b", "10.0.0.2")); err != nil {
			h.Fail(err)
			return
		}
		if _, err := mb.Join([]string{joinAddr("10.0.0.1")}); err != nil {
			h.Fail(err)
		}
		upB = true
	}, dsttest.NeverCrash)
	bootC := 0
	c := h.Machine("10.0.0.3", func(w *dst.World) {
		if bootC++; bootC > 1 {
			return // restarted by the recovery phase: no memberlist, so c stays dead
		}
		m, err := Create(scriptConf(w, "c", "10.0.0.3"))
		if err != nil {
			h.Fail(err)
			return
		}
		if _, err := m.Join([]string{joinAddr("10.0.0.1")}); err != nil {
			h.Fail(err)
		}
		upC = true
	}, dsttest.NeverCrash)
	h.Go(func(w *dst.World) {
		for !upB || !upC || ma.NumMembers() < 3 {
			w.Sleep(10 * time.Millisecond)
		}
		*members = (*members)[:0]
		for _, n := range ma.Members() {
			*members = append(*members, n.State)
		}
		mb.Leave(time.Second)
		mb.Shutdown()
		c.Kill()
		for *left == 99 || *dead == 99 {
			w.Sleep(10 * time.Millisecond)
		}

	})
}
