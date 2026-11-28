//go:build dstbugs

package memberlist

// S2 and S3 (DST.md 7): UpdateNode and Leave take the local node's
// incarnation, release the node lock, and only then apply it; a
// refutation in between takes a higher one, and the update or the leave
// is dropped as old.

import (
	"fmt"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// TestRefutationRacesUpdateAndLeave: a's UpdateNode (then its Leave) is
// suspected by b, as it were, between taking its incarnation and applying
// it (the selfRace hook: the refutation a suspicion arriving then would
// make). Upstream, UpdateNode times out with the new meta never applied,
// and Leave leaves a alive, in every seed; with fix-retry-self-inc both
// work in every seed.
// Fails if: either doesn't hold.
func TestRefutationRacesUpdateAndLeave(t *testing.T) {
	type outcome struct {
		updateErr, leaveErr error
		meta                string
		state               NodeStateType
	}
	run := func(bugs string) (outs []outcome) {
		withBugs(bugs, func() {
			rep := dsttest.Sweep(dsttest.Options{Seeds: 5, FaultPhase: time.Second, RecoveryPhase: 20 * time.Second, DeterminismChecks: -1, Parallel: 1}, func(h *dsttest.Harness) {
				var o outcome
				selfRaces(h, &o.updateErr, &o.leaveErr, &o.meta, &o.state)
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
		if o.updateErr == nil || o.meta == "new" || o.leaveErr == nil || o.state == StateLeft {
			t.Errorf("upstream: UpdateNode returned %v with meta %q, Leave returned %v with a %s; want both to fail (S2, S3)", o.updateErr, o.meta, o.leaveErr, o.state.metricsString())
		}
	}
	for _, o := range run("fix-retry-self-inc") {
		if o.updateErr != nil || o.meta != "new" || o.leaveErr != nil || o.state != StateLeft {
			t.Errorf("with fix-retry-self-inc: UpdateNode returned %v with meta %q, Leave returned %v with a %s; want nil, new, nil, left", o.updateErr, o.meta, o.leaveErr, o.state.metricsString())
		}
	}
}

// metaDelegate serves a node's meta.
type metaDelegate struct{ meta *string }

func (d metaDelegate) NodeMeta(int) []byte                 { return []byte(*d.meta) }
func (d metaDelegate) NotifyMsg([]byte)                    {}
func (d metaDelegate) GetBroadcasts(int, int) [][]byte     { return nil }
func (d metaDelegate) LocalState(bool) []byte              { return nil }
func (d metaDelegate) MergeRemoteState(buf []byte, j bool) {}

// selfRaces is the scenario: a and b; once they know each other, a
// updates its meta, then leaves, each raced by a refutation.
func selfRaces(h *dsttest.Harness, updateErr, leaveErr *error, meta *string, state *NodeStateType) {
	var ma *Memberlist
	upB := false
	h.Machine("10.0.0.1", func(w *dst.World) {
		c := scriptConf(w, "a", "10.0.0.1")
		m := "old"
		c.Delegate = metaDelegate{&m}
		c.dstHooks = &dstHooks{selfRace: func(ml *Memberlist, op string) {
			ml.nodeLock.RLock()
			inc := ml.nodeMap["a"].Incarnation
			ml.nodeLock.RUnlock()
			ml.suspectNode(&suspect{Incarnation: inc, Node: "a", From: "b"}) // a refutes: inc+1
		}}
		var err error
		if ma, err = Create(c); err != nil {
			h.Fail(err)
			return
		}
		for !upB || ma.NumMembers() < 2 {
			w.Sleep(10 * time.Millisecond)
		}
		m = "new"
		*updateErr = ma.UpdateNode(2 * time.Second)
		ma.nodeLock.RLock()
		*meta = string(ma.nodeMap["a"].Meta)
		ma.nodeLock.RUnlock()
		*leaveErr = ma.Leave(2 * time.Second)
		ma.nodeLock.RLock()
		*state = ma.nodeMap["a"].State
		ma.nodeLock.RUnlock()
	}, dsttest.NeverCrash)
	h.Machine("10.0.0.2", func(w *dst.World) {
		m, err := Create(scriptConf(w, "b", "10.0.0.2"))
		if err != nil {
			h.Fail(err)
			return
		}
		w.Sleep(10 * time.Millisecond)
		if _, err := m.Join([]string{joinAddr("10.0.0.1")}); err != nil {
			h.Fail(fmt.Errorf("join: %w", err))
		}
		upB = true
	}, dsttest.NeverCrash)
}
