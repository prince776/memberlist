//go:build dstbugs

package memberlist

// N7 (DST.md 20): Join checks nothing between its addresses, so a Join
// that Shutdown overtook goes on through them and pushes the shut-down
// instance's state, stale by then, to whichever answers.

import (
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// TestJoinInFlightAfterShutdown: b joins [a machine cut off from it, a];
// 10ms in, while the first dial waits out TCPTimeout, b shuts down. Then
// a must never hold b. Upstream, a learns b alive from b's push in 5 of 5
// seeds, after b's Shutdown; with fix-join-in-flight, in none.
// Fails if: either doesn't hold, or (against vacuity) the same Join with
// no Shutdown doesn't make a hold b.
func TestJoinInFlightAfterShutdown(t *testing.T) {
	run := func(bugs string, shutdown bool) (learned, runs int) {
		withBugs(bugs, func() {
			rep := dsttest.Sweep(dsttest.Options{Seeds: 5, FaultPhase: time.Second, RecoveryPhase: 5 * time.Second, DeterminismChecks: -1, Parallel: 1}, func(h *dsttest.Harness) {
				var ma *Memberlist
				seen := false
				h.Machine("10.0.0.1", func(w *dst.World) {
					var err error
					if ma, err = Create(scriptConf(w, "a", "10.0.0.1")); err != nil {
						h.Fail(err)
						return
					}
					for !seen {
						seen = ma.NumMembers() > 1
						w.Sleep(time.Millisecond)
					}
				}, dsttest.NeverCrash)
				// A third machine b can't reach: its dial waits out TCPTimeout.
				h.Machine("10.0.0.9", func(w *dst.World) {}, dsttest.NeverCrash)
				h.Partition([]string{"10.0.0.2"}, []string{"10.0.0.9"})
				h.Machine("10.0.0.2", func(w *dst.World) {
					mb, err := Create(scriptConf(w, "b", "10.0.0.2"))
					if err != nil {
						h.Fail(err)
						return
					}
					w.Go(func() { _, _ = mb.Join([]string{joinAddr("10.0.0.9"), joinAddr("10.0.0.1")}) })
					if shutdown {
						w.Sleep(10 * time.Millisecond)
						_ = mb.Shutdown()
					}
				}, dsttest.NeverCrash)
				h.Final("record", func(w *dst.World) error {
					runs++
					if seen {
						learned++
					}
					return nil
				})
			})
			if !rep.OK() {
				t.Fatalf("%s: %v", bugs, rep.Failed[0].Err)
			}
		})
		return
	}
	if l, n := run("", false); l != n {
		t.Fatalf("no Shutdown: a learned b in %d of %d seeds; want all (the Join reaches a)", l, n)
	}
	if l, n := run("", true); l != n {
		t.Errorf("upstream: a learned b from its push after Shutdown in %d of %d seeds; want all (N7)", l, n)
	}
	if l, _ := run("fix-join-in-flight", true); l != 0 {
		t.Errorf("with fix-join-in-flight: a learned b in %d seeds; want none", l)
	}
}
