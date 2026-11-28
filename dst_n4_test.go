//go:build dstbugs

package memberlist

// N4 (DST.md 18): a reliable user message carries no target name, so one
// sent to a node at an address it has left reaches whichever node holds
// that address now (Kubernetes reuses pod addresses). Pings check their
// target's name; user messages don't.

import (
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// recvDelegate records the user messages a node gets.
type recvDelegate struct{ got *[]string }

func (d recvDelegate) NodeMeta(int) []byte             { return nil }
func (d recvDelegate) NotifyMsg(b []byte)              { *d.got = append(*d.got, string(b)) }
func (d recvDelegate) GetBroadcasts(int, int) [][]byte { return nil }
func (d recvDelegate) LocalState(bool) []byte          { return nil }
func (d recvDelegate) MergeRemoteState([]byte, bool)   {}

// TestUserMessageToReusedAddress: a and b form a cluster; b's process is
// killed and a new node, c, starts at b's address (c alone: it joins no
// one) before a notices. a's SendReliable to b, at its address, reaches
// c upstream in every seed; with fix-user-msg-target, c drops it, and
// with fix-reliable-ack too, a's SendReliable returns an error.
// Fails if: any of the three doesn't hold.
func TestUserMessageToReusedAddress(t *testing.T) {
	type outcome struct {
		cGot    []string
		sendErr error
	}
	run := func(bugs string) (outs []outcome) {
		withBugs(bugs, func() {
			rep := dsttest.Sweep(dsttest.Options{Seeds: 5, FaultPhase: time.Second, RecoveryPhase: 10 * time.Second, DeterminismChecks: -1, Parallel: 1}, func(h *dsttest.Harness) {
				var o outcome
				var ma *Memberlist
				bUp, cUp := false, false
				h.Machine("10.0.0.1", func(w *dst.World) {
					var err error
					if ma, err = Create(scriptConf(w, "a", "10.0.0.1")); err != nil {
						h.Fail(err)
					}
				}, dsttest.NeverCrash)
				boots := 0
				m2 := h.Machine("10.0.0.2", func(w *dst.World) {
					boots++
					if boots == 1 {
						mb, err := Create(scriptConf(w, "b", "10.0.0.2"))
						if err != nil {
							h.Fail(err)
							return
						}
						w.Sleep(10 * time.Millisecond)
						if _, err := mb.Join([]string{joinAddr("10.0.0.1")}); err != nil {
							h.Fail(err)
						}
						bUp = true
						return
					}
					if boots > 2 {
						return // the recovery phase's restart
					}
					conf := scriptConf(w, "c", "10.0.0.2")
					conf.Delegate = recvDelegate{&o.cGot}
					if _, err := Create(conf); err != nil {
						h.Fail(err)
						return
					}
					cUp = true
				})
				h.Go(func(w *dst.World) {
					for !bUp || ma.NumMembers() < 2 {
						w.Sleep(time.Millisecond)
					}
					var b *Node
					for _, n := range ma.Members() {
						if n.Name == "b" {
							b = n
						}
					}
					m2.Kill()
					m2.Restart()
					for !cUp {
						w.Sleep(time.Millisecond)
					}
					o.sendErr = ma.SendReliable(b, []byte("for b"))
					w.Sleep(100 * time.Millisecond)
				})
				h.Final("record", func(*dst.World) error { outs = append(outs, o); return nil })
			})
			if !rep.OK() {
				t.Fatalf("%s: %v", bugs, rep.Failed[0].Err)
			}
			if len(outs) != rep.Runs || rep.Runs == 0 {
				t.Fatalf("%s: %d outcomes of %d seeds", bugs, len(outs), rep.Runs)
			}
		})
		return
	}
	for _, o := range run("") {
		if len(o.cGot) != 1 || o.cGot[0] != "for b" {
			t.Errorf("upstream: c got %q; want b's message (N4)", o.cGot)
		}
	}
	for _, o := range run("fix-user-msg-target") {
		if len(o.cGot) != 0 {
			t.Errorf("with fix-user-msg-target: c got %q", o.cGot)
		}
	}
	for _, o := range run("fix-user-msg-target,fix-reliable-ack") {
		if len(o.cGot) != 0 || o.sendErr == nil {
			t.Errorf("with fix-user-msg-target and fix-reliable-ack: c got %q, SendReliable returned %v; want nothing, an error", o.cGot, o.sendErr)
		}
	}
}

// TestUserMessageToReusedAddressReal is N4 on the real World: real UDP and
// TCP on the loopback, as the upstream draft's reproduction (DST.md 11).
// b is shut down and c starts on b's port before a notices; a's
// SendReliable to b reaches c upstream; with fix-user-msg-target it
// doesn't. Fails if: either doesn't hold.
func TestUserMessageToReusedAddressReal(t *testing.T) {
	run := func(bugs string) (cGot []string) {
		withBugs(bugs, func() {
			conf := func(name string, port int) *Config {
				c := DefaultLocalConfig()
				c.Name, c.BindAddr, c.BindPort, c.AdvertisePort = name, "127.0.0.1", port, port
				c.LogOutput = discard{}
				return c
			}
			a, err := Create(conf("a", 0))
			if err != nil {
				t.Fatal(err)
			}
			defer a.Shutdown()
			b, err := Create(conf("b", 0))
			if err != nil {
				t.Fatal(err)
			}
			port := int(b.LocalNode().Port)
			if _, err := b.Join([]string{a.LocalNode().Address()}); err != nil {
				t.Fatal(err)
			}
			var bNode *Node
			for _, n := range a.Members() {
				if n.Name == "b" {
					c := *n
					bNode = &c
				}
			}
			b.Shutdown() // no Leave: a still holds b alive
			cc := conf("c", port)
			cc.Delegate = recvDelegate{&cGot}
			c, err := Create(cc)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Shutdown()
			_ = a.SendReliable(bNode, []byte("for b"))
			time.Sleep(200 * time.Millisecond)
		})
		return
	}
	if got := run(""); len(got) != 1 || got[0] != "for b" {
		t.Errorf("upstream: c got %q; want b's message (N4)", got)
	}
	if got := run("fix-user-msg-target"); len(got) != 0 {
		t.Errorf("with fix-user-msg-target: c got %q", got)
	}
}
