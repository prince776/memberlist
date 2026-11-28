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

// TestEventAfterShutdownWedgesNodeLock: A, B and C form a cluster; A uses a
// ChannelEventDelegate (chanEvents) whose reader stops when A's Shutdown
// returns. B is
// cut off, so A suspects it; A shuts down; A's suspicion timer then fires
// and sends NotifyLeave(B) on the unread channel, under A's node lock. A
// later NumMembers on A never returns, and the node lock stays held: on
// every seed. (No candidate fix yet: memberlist code stays untouched until
// the confirmation baseline is done; the obvious one is to skip event
// delivery once Shutdown has begun.)
// Fails if: on some seed the event isn't sent after Shutdown, or
// NumMembers on A returns.
func TestEventAfterShutdownWedgesNodeLock(t *testing.T) {
	wedged, sentAfter := 0, 0
	rep := dsttest.Sweep(dsttest.Options{Seeds: 10, FaultPhase: 60 * time.Second, RecoveryPhase: time.Second, DeterminismChecks: -1, Parallel: 1, KeepGoing: true}, func(h *dsttest.Harness) {
		conf := func(w *dst.World, name, ip string) *Config {
			c := DefaultLocalConfig()
			c.Name, c.World = name, w
			c.BindAddr, c.AdvertiseAddr, c.BindPort, c.AdvertisePort = ip, ip, dstPort, dstPort
			c.Logger = log.New(logWriter{w}, name+" ", 0)
			return c
		}
		var aShut, suspected bool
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
			c.dstHooks = &dstHooks{changed: func(m *Memberlist, name string) {
				if s := m.nodeMap[name]; name == "b" && s != nil && s.State == StateSuspect {
					suspected = true
				}
			}}
			w.Go(func() { // the application's reader: stops at Shutdown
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
			for !suspected {
				w.Sleep(time.Millisecond)
			}
			am.Shutdown()
			aShut = true
			w.Sleep(30 * time.Second) // the suspicion times out (at most 6x the minimum)
			// The application asks the shut-down instance how many members
			// it had; it should get an answer.
			w.Go(func() {
				am.NumMembers()
			})
			w.Sleep(5 * time.Second)
			h.Heal()
		})
		h.Final("record", func(*dst.World) error {
			if am != nil && am.nodeMap["b"] != nil && am.nodeMap["b"].State == StateDead {
				sentAfter++
			}
			return nil
		})
	})
	// A wedged seed fails as stuck: the NumMembers goroutine waits for the
	// node lock that the blocked event send holds.
	for _, f := range rep.Failed {
		if strings.Contains(f.Err.Error(), "lock (read)") {
			wedged++
		} else {
			t.Errorf("seed %d failed otherwise: %v", f.Seed, f.Err)
		}
	}
	if wedged != rep.Runs {
		t.Errorf("upstream: NumMembers on the shut-down node wedged in %d of %d seeds; want all", wedged, rep.Runs)
	}
	t.Logf("NumMembers wedged on the node lock in %d of %d seeds; B marked dead after Shutdown (seeds that finished) %d", wedged, rep.Runs, sentAfter)

}
