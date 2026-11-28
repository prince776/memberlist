//go:build dstbugs

package memberlist

// N1 (DST.md 7): after Shutdown returns, memberlist still delivers events:
// suspicion timers and packet and stream handlers already running carry
// on. With ChannelEventDelegate the event is a channel send made under the
// node lock, so an application that stops reading its channel at Shutdown
// leaves a goroutine blocked with the node lock held, for good.

import (
	"log"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// chanEvents is ChannelEventDelegate on a World channel: each event is a
// blocking send ("this delegate will block until an event can be sent").
type chanEvents struct{ ch dst.Chan[NodeEvent] }

func (e chanEvents) NotifyJoin(n *Node)   { e.ch.Send(NodeEvent{NodeJoin, n}) }
func (e chanEvents) NotifyLeave(n *Node)  { e.ch.Send(NodeEvent{NodeLeave, n}) }
func (e chanEvents) NotifyUpdate(n *Node) { e.ch.Send(NodeEvent{NodeUpdate, n}) }

// s10 runs the S10 scenario under fix (a $DSTBUG value, "" for upstream)
// over 10 seeds and returns how many wedged: A, B and C form a cluster; A
// uses chanEvents, whose reader stops once A's Shutdown has returned. B is
// cut off, so A suspects it. A later NumMembers on A wedges if a delivery
// blocks holding the node lock.
//
//   - natural: A shuts down while suspecting B; the suspicion times out
//     afterwards and delivers NotifyLeave(B) to the stopped reader.
//   - forced: the check-then-act race. The NotifyLeave(B) delivery (at the
//     notifying hook, past any check) starts A's Shutdown, waits until it
//     has begun (or 200ms), then 50ms more, then delivers.
func s10(t *testing.T, fix string, forced bool) (wedged, runs int) {
	activeBug = fix
	os.Setenv("DSTBUG", fix)
	defer func() { activeBug = ""; os.Unsetenv("DSTBUG") }()
	rep := dsttest.Sweep(dsttest.Options{Seeds: 10, FaultPhase: 60 * time.Second, RecoveryPhase: time.Second, DeterminismChecks: -1, Parallel: 1, KeepGoing: true}, func(h *dsttest.Harness) {
		conf := func(w *dst.World, name, ip string) *Config {
			c := DefaultLocalConfig()
			c.Name, c.World = name, w
			c.BindAddr, c.AdvertiseAddr, c.BindPort, c.AdvertisePort = ip, ip, dstPort, dstPort
			c.Logger = log.New(logWriter{w}, name+" ", 0)
			return c
		}
		var aShut, suspected, shutNow, partitioned bool
		var am *Memberlist
		up := 0
		for _, n := range []struct{ name, ip string }{{"b", "10.0.0.2"}, {"c", "10.0.0.3"}} {
			h.Machine(n.ip, func(w *dst.World) {
				if _, err := Create(conf(w, n.name, n.ip)); err != nil {
					h.Fail(err)
					return
				}
				up++
			}, dsttest.NeverCrash)
		}
		h.Machine("10.0.0.1", func(w *dst.World) {
			raw := dst.MakeChan[NodeEvent](w, 0)
			c := conf(w, "a", "10.0.0.1")
			c.Events = chanEvents{raw}
			c.dstHooks = &dstHooks{
				changed: func(m *Memberlist, name string) {
					if s := m.nodeMap[name]; name == "b" && s != nil && s.State == StateSuspect {
						suspected = true
					}
				},
				notifying: func(m *Memberlist, et NodeEventType, n *Node) {
					if !forced || shutNow || !partitioned || et != NodeLeave || n.Name != "b" {
						return
					}
					shutNow = true
					for i := 0; i < 200 && !m.hasShutdown(); i++ {
						w.Sleep(time.Millisecond)
					}
					w.Sleep(50 * time.Millisecond)
				},
			}
			w.Go(func() { // the application's reader: stops once Shutdown has returned
				for !aShut {
					dst.Select(w,
						dst.OnRecv(raw, func(NodeEvent, bool) {}),
						dst.OnRecv(w.After(time.Millisecond), func(time.Time, bool) {}),
					)
				}
			})
			m, err := Create(c)
			if err != nil {
				h.Fail(err)
				return
			}
			am = m
			for up < 2 {
				w.Sleep(time.Millisecond)
			}
			if _, err := m.Join([]string{net.JoinHostPort("10.0.0.2", "7946"), net.JoinHostPort("10.0.0.3", "7946")}); err != nil {
				h.Fail(err)
				return
			}
		}, dsttest.NeverCrash)
		h.Go(func(w *dst.World) {
			for am == nil || am.NumMembers() < 3 {
				w.Sleep(10 * time.Millisecond)
			}
			h.Partition([]string{"10.0.0.2"}, []string{"10.0.0.1", "10.0.0.3"})
			partitioned = true
			if forced {
				for !shutNow {
					w.Sleep(time.Millisecond)
				}
			} else {
				for !suspected {
					w.Sleep(time.Millisecond)
				}
			}
			am.Shutdown()
			aShut = true
			w.Sleep(30 * time.Second) // the suspicion times out (at most 6x the minimum)
			// The application asks the shut-down instance how many members
			// it had; it should get an answer.
			w.Go(func() { am.NumMembers() })
			w.Sleep(5 * time.Second)
			h.Heal()
		})
	})
	// A wedged seed fails as stuck: the NumMembers goroutine waits for the
	// node lock that the blocked delivery holds.
	for _, f := range rep.Failed {
		if strings.Contains(f.Err.Error(), "lock (read)") {
			wedged++
		} else {
			t.Errorf("%q forced %v: seed %d failed otherwise: %v", fix, forced, f.Seed, f.Err)
		}
	}
	return wedged, rep.Runs
}

// TestEventAfterShutdownWedgesNodeLock: upstream, NumMembers on a node
// shut down with a stopped ChannelEventDelegate reader wedges on the node
// lock, in both scenarios, on every seed. Of the candidate fixes, the
// atomic check (fix-s10-check) holds only without the race; fix-s10-lock
// and fix-s10-unlock hold in both.
// Fails if: any variant's outcome in either scenario differs from that,
// on any seed.
func TestEventAfterShutdownWedgesNodeLock(t *testing.T) {
	for _, c := range []struct {
		fix             string
		natural, forced bool // wedges
	}{
		{"", true, true},
		{"fix-s10-check", false, true},
		{"fix-s10-lock", false, false},
		{"fix-s10-unlock", false, false},
	} {
		for _, forced := range []bool{false, true} {
			want := c.natural
			if forced {
				want = c.forced
			}
			w, runs := s10(t, c.fix, forced)
			t.Logf("%-15q forced %-5v: wedged in %d of %d seeds", c.fix, forced, w, runs)
			if want && w != runs || !want && w != 0 {
				t.Errorf("%q forced %v: wedged in %d of %d seeds, want %v on all", c.fix, forced, w, runs, want)
			}
		}
	}
}
