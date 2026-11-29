//go:build dstbugs

package memberlist

// N6 (DST.md 19): gossip skips a message larger than a packet, and an
// alive message carrying meta near MetaMaxSize doesn't fit a 512-byte
// UDPBufferSize, a config memberlist accepts. UpdateNode then waits for a
// broadcast that never goes out: forever with no timeout.

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// TestUpdateNodeMetaTooLargeForPacket: a and b, UDPBufferSize 512; b sets
// 500 bytes of meta and calls UpdateNode(0). Upstream it hasn't returned
// 15s later in any seed; with fix-meta-fits-packet it returns an error at
// once. Fails if: either doesn't hold, or (against vacuity) the same
// update with 100 bytes of meta doesn't return nil upstream.
func TestUpdateNodeMetaTooLargeForPacket(t *testing.T) {
	type outcome struct {
		returned bool
		err      error
	}
	run := func(bugs string, size int) (outs []outcome) {
		withBugs(bugs, func() {
			rep := dsttest.Sweep(dsttest.Options{Seeds: 5, FaultPhase: time.Second, RecoveryPhase: 15 * time.Second, DeterminismChecks: -1, Parallel: 1}, func(h *dsttest.Harness) {
				var o outcome
				var ma *Memberlist
				h.Machine("10.0.0.1", func(w *dst.World) {
					c := scriptConf(w, "a", "10.0.0.1")
					c.UDPBufferSize = 512
					var err error
					if ma, err = Create(c); err != nil {
						h.Fail(err)
					}
				}, dsttest.NeverCrash)
				h.Machine("10.0.0.2", func(w *dst.World) {
					c := scriptConf(w, "b", "10.0.0.2")
					c.UDPBufferSize = 512
					meta := "b"
					c.Delegate = metaDelegate{&meta}
					mb, err := Create(c)
					if err != nil {
						h.Fail(err)
						return
					}
					w.Sleep(10 * time.Millisecond)
					if _, err := mb.Join([]string{joinAddr("10.0.0.1")}); err != nil {
						h.Fail(err)
						return
					}
					for ma == nil || ma.NumMembers() < 2 {
						w.Sleep(10 * time.Millisecond)
					}
					meta = strings.Repeat("m", size)
					o.err = mb.UpdateNode(0)
					o.returned = true
				}, dsttest.NeverCrash)
				h.Final("record", func(*dst.World) error { outs = append(outs, o); return nil })
			})
			if !rep.OK() {
				t.Fatalf("%s: %v", bugs, rep.Failed[0].Err)
			}
		})
		return
	}
	for _, o := range run("", 100) {
		if !o.returned || o.err != nil {
			t.Fatalf("upstream, 100 bytes of meta: UpdateNode returned %v, %v; want nil", o.returned, o.err)
		}
	}
	for _, o := range run("", 500) {
		if o.returned {
			t.Errorf("upstream, 500 bytes of meta: UpdateNode(0) returned %v; want it still waiting (N6)", o.err)
		}
	}
	for _, o := range run("fix-meta-fits-packet", 500) {
		if !o.returned || o.err == nil {
			t.Errorf("with fix-meta-fits-packet: UpdateNode returned %v, %v; want an error", o.returned, o.err)
		}
	}
}

// TestCreateAgainAfterMetaRefused: with N6's fix on the creation path, a
// Create refused for its meta, then a Create with small meta on the same
// machine and port: another node must be able to join it.
// Fails if: the second instance isn't reachable (a probe of the harness's
// retry, round 3's join-flood seed 161).
func TestCreateAgainAfterMetaRefused(t *testing.T) {
	withBugs("fix-meta-fits-packet", func() {
		rep := dsttest.Sweep(dsttest.Options{Seeds: 3, FaultPhase: time.Second, RecoveryPhase: 5 * time.Second, DeterminismChecks: -1, Parallel: 1}, func(h *dsttest.Harness) {
			h.Machine("10.0.0.1", func(w *dst.World) {
				c := scriptConf(w, "a", "10.0.0.1")
				c.UDPBufferSize = 512
				meta := strings.Repeat("m", 500)
				c.Delegate = metaDelegate{&meta}
				if _, err := Create(c); err == nil {
					h.Fail(fmt.Errorf("Create accepted 500 bytes of meta"))
					return
				}
				meta = "a"
				if _, err := Create(c); err != nil {
					h.Fail(err)
				}
			}, dsttest.NeverCrash)
			h.Machine("10.0.0.2", func(w *dst.World) {
				c := scriptConf(w, "b", "10.0.0.2")
				mb, err := Create(c)
				if err != nil {
					h.Fail(err)
					return
				}
				w.Sleep(50 * time.Millisecond)
				if _, err := mb.Join([]string{joinAddr("10.0.0.1")}); err != nil {
					h.Fail(fmt.Errorf("join the second instance: %v", err))
				}
			}, dsttest.NeverCrash)
		})
		if !rep.OK() {
			t.Fatalf("%v", rep.Failed[0].Err)
		}
	})
}
