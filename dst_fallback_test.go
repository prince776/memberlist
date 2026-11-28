//go:build dstbugs

package memberlist

// #149 (DST.md 17, A2): a probe's TCP fallback ping is given the probe's
// own deadline, ProbeInterval after the probe started, though it starts
// only once the direct ping has timed out: with ProbeTimeout ≥
// ProbeInterval it has no time at all.

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// mutedUDP is a NetTransport whose datagrams never leave: b's acks are
// lost while its TCP works (a firewall dropping UDP one way).
type mutedUDP struct{ *NetTransport }

func (t mutedUDP) WriteTo(b []byte, addr string) (time.Time, error) { return t.w.Now(), nil }
func (t mutedUDP) WriteToAddress(b []byte, a Address) (time.Time, error) {
	return t.w.Now(), nil
}

// TestFallbackAfterLongProbeTimeout: b's datagrams are dropped, its TCP
// works, so each of a's probes of b succeeds only by the TCP fallback.
// With ProbeTimeout 200ms and ProbeInterval 150ms, upstream's fallback
// starts past its deadline and a suspects b in every seed; with
// ProbeInterval 1s it has 800ms and a never does. With fix-fallback-
// deadline a never suspects b in either; with the fallback skipped
// (planted: fallback-never), it does even at 1s.
// Fails if: any of the four doesn't hold.
func TestFallbackAfterLongProbeTimeout(t *testing.T) {
	run := func(bugs string, pi time.Duration) (suspected, seeds int) {
		withBugs(bugs, func() {
			rep := dsttest.Sweep(dsttest.Options{Seeds: 5, FaultPhase: 5 * time.Second, RecoveryPhase: time.Second, DeterminismChecks: -1, Parallel: 1}, func(h *dsttest.Harness) {
				n := 0
				fallbackScenario(h, pi, func() { n++ })
				h.Final("count", func(*dst.World) error {
					if n > 0 {
						suspected++
					}
					return nil
				})
			})
			if !rep.OK() {
				t.Fatalf("%s, PI %v: %v", bugs, pi, rep.Failed[0].Err)
			}
			seeds = rep.Runs
		})
		return
	}
	for _, c := range []struct {
		bugs    string
		pi      time.Duration
		suspect bool
	}{
		{"", 150 * time.Millisecond, true},
		{"", time.Second, false},
		{"fix-fallback-deadline", 150 * time.Millisecond, false},
		{"fix-fallback-deadline", time.Second, false},
		{"fix-fallback-deadline,fallback-never", time.Second, true},
	} {
		t.Run(fmt.Sprintf("%s/%v", c.bugs, c.pi), func(t *testing.T) {
			s, n := run(c.bugs, c.pi)
			if c.suspect && s != n || !c.suspect && s != 0 {
				t.Errorf("a suspected b, reachable over TCP, in %d of %d seeds; want %v", s, n, map[bool]string{true: "all", false: "none"}[c.suspect])
			}
		})
	}
}

// fallbackScenario: a and b, b's datagrams dropped; suspected is called
// each time a holds b anything but alive.
func fallbackScenario(h *dsttest.Harness, pi time.Duration, suspected func()) {
	conf := func(w *dst.World, name, ip string) *Config {
		c := scriptConf(w, name, ip)
		c.ProbeTimeout, c.ProbeInterval = 200*time.Millisecond, pi
		return c
	}
	h.Machine("10.0.0.1", func(w *dst.World) {
		c := conf(w, "a", "10.0.0.1")
		c.dstHooks = &dstHooks{changed: func(m *Memberlist, name string) {
			if s, ok := m.nodeMap[name]; ok && name == "b" && s.State != StateAlive {
				suspected()
			}
		}}
		if _, err := Create(c); err != nil {
			h.Fail(err)
		}
	}, dsttest.NeverCrash)
	h.Machine("10.0.0.2", func(w *dst.World) {
		c := conf(w, "b", "10.0.0.2")
		nt, err := NewNetTransport(&NetTransportConfig{BindAddrs: []string{"10.0.0.2"}, BindPort: dstPort, Logger: c.Logger, World: w})
		if err != nil {
			h.Fail(err)
			return
		}
		c.Transport = mutedUDP{nt}
		m, err := Create(c)
		if err != nil {
			h.Fail(err)
			return
		}
		w.Sleep(10 * time.Millisecond)
		if _, err := m.Join([]string{joinAddr("10.0.0.1")}); err != nil {
			h.Fail(err)
		}
	}, dsttest.NeverCrash)
}

// TestFallbackDialWithoutTimeout (N5, DST.md 18): with ProbeTimeout 200ms
// and ProbeInterval 150ms the direct wait ends when the ack handler
// expires, at the probe's deadline exactly, so the fallback's dial
// timeout, Until(deadline), is zero: no timeout. b loses power (silent);
// upstream, a's probe loop waits on that dial, and a doesn't suspect b
// within 10s in any seed; with fix-fallback-deadline it does within 2s.
// Fails if: either doesn't hold.
func TestFallbackDialWithoutTimeout(t *testing.T) {
	var lefts []time.Duration
	run := func(bugs string) (within []time.Duration) {
		withBugs(bugs, func() {
			rep := dsttest.Sweep(dsttest.Options{Seeds: 5, FaultPhase: time.Second, RecoveryPhase: 25 * time.Second, DeterminismChecks: -1, Parallel: 1}, func(h *dsttest.Harness) {
				var crashed, suspected time.Time
				up := false
				h.Machine("10.0.0.1", func(w *dst.World) {
					c := scriptConf(w, "a", "10.0.0.1")
					c.ProbeTimeout, c.ProbeInterval = 200*time.Millisecond, 150*time.Millisecond
					c.dstHooks = &dstHooks{changed: func(m *Memberlist, name string) {
						if s, ok := m.nodeMap[name]; ok && name == "b" && s.State != StateAlive && suspected.IsZero() && !crashed.IsZero() {
							suspected = h.World().Now()
						}
					}, fallback: func(m *Memberlist, target string, deadline time.Time) {
						lefts = append(lefts, deadline.Sub(m.world().Now()))
					}}
					if _, err := Create(c); err != nil {
						h.Fail(err)
					}
				}, dsttest.NeverCrash)
				boots := 0
				b := h.Machine("10.0.0.2", func(w *dst.World) {
					if boots++; boots > 1 {
						return // the recovery phase's restart: no memberlist
					}
					c := scriptConf(w, "b", "10.0.0.2")
					c.ProbeTimeout, c.ProbeInterval = 200*time.Millisecond, 150*time.Millisecond
					m, err := Create(c)
					if err != nil {
						h.Fail(err)
						return
					}
					w.Sleep(10 * time.Millisecond)
					if _, err := m.Join([]string{joinAddr("10.0.0.1")}); err != nil {
						h.Fail(err)
					}
					up = true
				})
				h.Go(func(w *dst.World) {
					for !up {
						w.Sleep(time.Millisecond)
					}
					w.Sleep(3 * time.Second) // awareness back to 1
					crashed = w.Now()
					b.Crash()
				})
				h.Final("record", func(*dst.World) error {
					d := 20 * time.Second
					if !suspected.IsZero() {
						d = suspected.Sub(crashed)
					}
					within = append(within, d)
					return nil
				})
			})
			if !rep.OK() {
				t.Fatalf("%s: %v", bugs, rep.Failed[0].Err)
			}
		})
		return
	}
	ups := run("")
	if !slices.Contains(lefts, 0) {
		t.Fatalf("upstream: no fallback started with exactly no time left (%v): the scenario doesn't reach N5", lefts)
	}
	for _, d := range ups {
		if d < 10*time.Second {
			t.Errorf("upstream: a suspected b %v after it lost power; want the probe loop stalled for over 10s (N5)", d)
		}
	}
	for _, d := range run("fix-fallback-deadline") {
		if d > 2*time.Second {
			t.Errorf("with fix-fallback-deadline: a suspected b only %v after it lost power", d)
		}
	}
}
