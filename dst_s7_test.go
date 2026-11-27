//go:build dstbugs

package memberlist

// S7 (DST.md 7): SendReliable's doc says "Delivery is guaranteed if no
// error is returned", but it returns as soon as conn.Write has handed the
// bytes to the socket, and nothing acknowledges them. The receiver gives
// the whole exchange one deadline, TCPTimeout from accepting the
// connection; bytes that come later (a sender stalled after connecting, a
// lost segment's 200ms retransmission, a slow link) fail its read, and it
// drops the message, while the sender has already returned nil.

import (
	"log"
	"net"
	"os"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// msgSink is a Delegate that records the user messages it gets.
type msgSink struct{ got [][]byte }

func (d *msgSink) NodeMeta(int) []byte                 { return nil }
func (d *msgSink) NotifyMsg(b []byte)                  { d.got = append(d.got, append([]byte(nil), b...)) }
func (d *msgSink) GetBroadcasts(int, int) [][]byte     { return nil }
func (d *msgSink) LocalState(bool) []byte              { return nil }
func (d *msgSink) MergeRemoteState(buf []byte, _ bool) {}

// TestReliableLostAfterStall: A's goroutine stalls (a GC pause, CPU
// starvation) for twice TCPTimeout between SendReliable connecting to B
// and writing the message. B's read deadline passes and it closes the
// connection; A then writes, which succeeds (the bytes reach A's socket;
// B's reset comes back later), and SendReliable returns nil. Upstream, B
// never gets the message, on every seed; with the candidate fix
// (fix-reliable-ack: B acknowledges after handing the message to its
// delegate, and SendReliable waits for it) SendReliable reports an error
// instead, on every seed.
// Fails if: upstream ever delivers or errors (the stall didn't lose the
// message), or the fix ever returns nil without delivering.
func TestReliableLostAfterStall(t *testing.T) {
	type outcome struct{ nilErr, delivered int }
	run := func(fix string) (o outcome, runs int) {
		activeBug = fix
		os.Setenv("DSTBUG", fix)
		defer func() { activeBug = ""; os.Unsetenv("DSTBUG") }()
		rep := dsttest.Sweep(dsttest.Options{Seeds: 10, FaultPhase: 5 * time.Second, RecoveryPhase: time.Second, DeterminismChecks: -1, Parallel: 1}, func(h *dsttest.Harness) {
			const tcpTimeout = 200 * time.Millisecond
			conf := func(w *dst.World, name, ip string) *Config {
				c := DefaultLocalConfig()
				c.Name, c.World = name, w
				c.BindAddr, c.AdvertiseAddr, c.BindPort, c.AdvertisePort = ip, ip, dstPort, dstPort
				c.TCPTimeout = tcpTimeout
				c.Logger = log.New(logWriter{w}, name+" ", 0)
				return c
			}
			sink := &msgSink{}
			var bUp, sent bool
			var sendErr error
			h.Machine("10.0.0.2", func(w *dst.World) {
				c := conf(w, "b", "10.0.0.2")
				c.Delegate = sink
				if _, err := Create(c); err != nil {
					h.Fail(err)
					return
				}
				bUp = true
			}, dsttest.NeverCrash)
			h.Machine("10.0.0.1", func(w *dst.World) {
				c := conf(w, "a", "10.0.0.1")
				c.dstHooks = &dstHooks{dialed: func(*Memberlist) { w.Sleep(2 * tcpTimeout) }}
				m, err := Create(c)
				if err != nil {
					h.Fail(err)
					return
				}
				for !bUp {
					w.Sleep(time.Millisecond)
				}
				sendErr = m.SendReliable(&Node{Name: "b", Addr: net.ParseIP("10.0.0.2"), Port: dstPort}, []byte("hello"))
				sent = true
			}, dsttest.NeverCrash)
			h.Final("record", func(*dst.World) error {
				if !sent {
					h.Failf("SendReliable never returned")
				}
				if sendErr == nil {
					o.nilErr++
				}
				if len(sink.got) > 0 {
					o.delivered++
				}
				return nil
			})
		})
		if !rep.OK() {
			t.Fatalf("%v", rep.Failed[0].Err)
		}
		return o, rep.Runs
	}
	if o, runs := run(""); o.nilErr != runs || o.delivered != 0 {
		t.Errorf("upstream: SendReliable returned nil in %d of %d seeds and delivered in %d; want nil and lost in all", o.nilErr, runs, o.delivered)
	}
	if o, runs := run("fix-reliable-ack"); o.nilErr != 0 || o.delivered != 0 {
		t.Errorf("with fix-reliable-ack: SendReliable returned nil in %d of %d seeds, delivered in %d; want an error and no delivery in all", o.nilErr, runs, o.delivered)
	}
}
