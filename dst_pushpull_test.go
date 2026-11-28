//go:build dstbugs

package memberlist

// C24 (DST.md 17, A14): an incoming push-pull is refused as "too many
// pending" only when maxPushPullRequests handlers already run (#259).

import (
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// slowMerge is a Delegate whose MergeRemoteState takes 50ms.
type slowMerge struct{ w *dst.World }

func (d slowMerge) NodeMeta(int) []byte             { return nil }
func (d slowMerge) NotifyMsg([]byte)                {}
func (d slowMerge) GetBroadcasts(int, int) [][]byte { return nil }
func (d slowMerge) LocalState(bool) []byte          { return []byte("s") }
func (d slowMerge) MergeRemoteState([]byte, bool) {
	if d.w != nil {
		d.w.Sleep(50 * time.Millisecond)
	}
}

// TestPushPullRefusedOnlyWhenFull: b push-pulls with a 200 times, 2ms
// apart; a's MergeRemoteState takes 50ms, so some 25 handlers overlap.
// Upstream refuses none; with the counter leaking (planted:
// pushpull-handler-leaks) a refuses from the 128th on though few run,
// which C24 (refused with fewer than maxPushPullRequests running) reports.
// Fails if: either doesn't hold.
func TestPushPullRefusedOnlyWhenFull(t *testing.T) {
	run := func(bugs string) (refused, wrong, peak int) {
		withBugs(bugs, func() {
			rep := dsttest.Sweep(dsttest.Options{Seeds: 3, FaultPhase: time.Second, RecoveryPhase: 10 * time.Second, DeterminismChecks: -1, Parallel: 1}, func(h *dsttest.Harness) {
				var mb *Memberlist
				up := false
				h.Machine("10.0.0.1", func(w *dst.World) {
					c := scriptConf(w, "a", "10.0.0.1")
					c.Delegate = slowMerge{w}
					running := 0
					c.dstHooks = &dstHooks{pushPull: func(m *Memberlist, delta int, r bool) {
						running += delta
						peak = max(peak, running)
						if r {
							refused++
							if running < maxPushPullRequests {
								wrong++
							}
						}
					}}
					if _, err := Create(c); err != nil {
						h.Fail(err)
					}
				}, dsttest.NeverCrash)
				h.Machine("10.0.0.2", func(w *dst.World) {
					c := scriptConf(w, "b", "10.0.0.2")
					c.PushPullInterval = 0
					c.Delegate = slowMerge{} // sends state; merges at once
					var err error
					if mb, err = Create(c); err != nil {
						h.Fail(err)
						return
					}
					up = true
				}, dsttest.NeverCrash)
				h.Go(func(w *dst.World) {
					for !up {
						w.Sleep(time.Millisecond)
					}
					for range 200 {
						mb.world().Go(func() { _ = mb.pushPullNode(Address{Addr: joinAddr("10.0.0.1"), Name: "a"}, false) })
						w.Sleep(2 * time.Millisecond)
					}
					w.Sleep(time.Second)
				})
			})
			if !rep.OK() {
				t.Fatalf("%s: %v", bugs, rep.Failed[0].Err)
			}
		})
		return
	}
	if refused, _, peak := run(""); refused != 0 || peak < 10 {
		t.Errorf("upstream: %d push-pulls refused, at most %d handlers at once; want none refused, and some overlap", refused, peak)
	}
	if refused, wrong, _ := run("pushpull-handler-leaks"); wrong == 0 {
		t.Errorf("pushpull-handler-leaks: %d refused, %d with fewer than %d running; want C24 to see some", refused, wrong, maxPushPullRequests)
	}
}
