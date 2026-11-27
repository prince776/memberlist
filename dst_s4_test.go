//go:build dstbugs

package memberlist

// S4 (DST.md 7): an ack carries only a sequence number, and a process's
// sequence numbers start at 1, so an ack meant for an earlier process of
// the same node completes the new process's probe of another node.

import (
	"log"
	"net"
	"os"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// TestStaleAckAfterRestart: A's first process pings B while B is paused
// (a GC or VM stall), so the ping waits in B's socket. A is killed and
// restarted; its new process pings C, which runs no memberlist at all.
// B resumes and acks the old ping, with the same sequence number (1).
// Upstream, A's Ping of C succeeds on every seed; with the candidate fix
// (fix-random-seq: sequence numbers start at random) it fails as it must.
// Fails if: the bug doesn't reproduce without the fix, or the fix doesn't
// remove it.
func TestStaleAckAfterRestart(t *testing.T) {
	run := func(fix string) (wrong, runs int) {
		activeBug = fix
		os.Setenv("DSTBUG", fix)
		defer func() { activeBug = ""; os.Unsetenv("DSTBUG") }()
		rep := dsttest.Sweep(dsttest.Options{Seeds: 10, FaultPhase: 5 * time.Second, RecoveryPhase: time.Second, DeterminismChecks: -1, Parallel: 1}, func(h *dsttest.Harness) {
			staleAck(h, func(pingErr error) {
				if pingErr == nil {
					wrong++
				}
			})
		})
		if !rep.OK() {
			t.Fatalf("%v", rep.Failed[0].Err)
		}
		return wrong, rep.Runs
	}
	if wrong, runs := run(""); wrong != runs {
		t.Errorf("upstream: a's Ping of c (no memberlist there) succeeded in %d of %d seeds; want all (the stale ack from b)", wrong, runs)
	}
	if wrong, runs := run("fix-random-seq"); wrong != 0 {
		t.Errorf("with fix-random-seq: a's Ping of c succeeded in %d of %d seeds; want none", wrong, runs)
	}
}

// staleAck is the scenario; record gets a's Ping of c's error.
func staleAck(h *dsttest.Harness, record func(error)) {
	{
		conf := func(w *dst.World, name, ip string) *Config {
			c := DefaultLocalConfig()
			c.Name, c.World = name, w
			c.BindAddr, c.AdvertiseAddr, c.BindPort, c.AdvertisePort = ip, ip, dstPort, dstPort
			c.ProbeInterval, c.ProbeTimeout = time.Hour, 300*time.Millisecond // no probes of its own
			c.GossipInterval, c.PushPullInterval = 0, 0
			c.Logger = log.New(logWriter{w}, name+" ", 0)
			return c
		}
		var bUp, bPaused, pinged, firstDone, done bool
		var pingErr error
		bootA := 0
		a := h.Machine("10.0.0.1", func(w *dst.World) {
			bootA++
			m, err := Create(conf(w, "a", "10.0.0.1"))
			if err != nil {
				h.Fail(err)
				return
			}
			for !bPaused {
				w.Sleep(time.Millisecond)
			}
			if bootA == 1 {
				_, err := m.Ping("b", &net.UDPAddr{IP: net.ParseIP("10.0.0.2"), Port: dstPort})
				if err == nil {
					h.Failf("a's first ping of b, paused, succeeded")
				}
				firstDone = true
				return
			}
			pinged = true
			_, pingErr = m.Ping("c", &net.UDPAddr{IP: net.ParseIP("10.0.0.3"), Port: dstPort})
			done = true
		}, dsttest.NeverCrash)
		b := h.Machine("10.0.0.2", func(w *dst.World) {
			if _, err := Create(conf(w, "b", "10.0.0.2")); err != nil {
				h.Fail(err)
			}
			bUp = true
		}, dsttest.NeverCrash)
		h.Machine("10.0.0.3", func(w *dst.World) {}, dsttest.NeverCrash) // c: no memberlist
		h.Go(func(w *dst.World) {
			wait := func(cond *bool) {
				for !*cond {
					w.Sleep(time.Millisecond)
				}
			}
			wait(&bUp) // b listens, then stalls
			b.Pause()
			bPaused = true
			wait(&firstDone)
			a.Kill()
			a.Restart()
			wait(&pinged)
			w.Sleep(50 * time.Millisecond) // a's ping of c is out
			b.Resume()
			wait(&done)
		})
		h.Final("record", func(*dst.World) error { record(pingErr); return nil })
	}
}
