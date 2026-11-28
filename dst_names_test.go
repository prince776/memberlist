package memberlist

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// check is one of the cluster's named invariants (DST.md 6): a hook or a
// workload goroutine that sees it broken records the violation
// (cluster.failf), and an Always of the check's name reports it at the
// next scheduling step, so a failure carries the name of the check that
// caught it (dsttest.Plants matches on it).
type check int

const (
	C1 check = iota
	C2
	C3
	C4
	C5
	C6
	C7
	C9
	C10
	C11
	C12
	C13
	C14
	C15
	C16
	C17
	C18
	C19
	C20
	C21
	C22
	C23
	C24
	C25
	C26
	C27
	nCheck
)

var checkName = [nCheck]string{
	C1:  "C1 an entry only moves forward",
	C2:  "C2 a running process holds itself alive",
	C3:  "C3 a refutation outbids its accusation",
	C4:  "C4 left only after a leave",
	C5:  "C5 converged within B",
	C6:  "C6 a lost machine detected within D",
	C7:  "C7 no suspicion under its floor",
	C9:  "C9 events agree with the node map",
	C10: "C10 a left node returns only as a new process",
	C11: "C11 user state genuine and converged",
	C12: "C12 Leave leaves",
	C13: "C13 UpdateNode applies and returns",
	C14: "C14 messages genuine, each once",
	C15: "C15 an ack completes only its own probe",
	C16: "C16 a join every member refuses fails",
	C17: "C17 the TCP fallback gets a probe interval",
	C18: "C18 no stale death",
	C19: "C19 no revival of a detected loss",
	C20: "C20 Join after Leave is refused",
	C21: "C21 events carry the node map's state",
	C22: "C22 no node holds the intruder after a key rollout",
	C23: "C23 one live address per name",
	C24: "C24 push-pull refused only when full",
	C25: "C25 a failed probe tried its TCP fallback",
	C26: "C26 an AliveDelegate's refusals keep nodes out",
	C27: "C27 a shut-down instance starts no exchange",
}

// The Final checks, at the end of the recovery phase.
const (
	finalC8  = "C8 strict accuracy inside the envelope"
	finalC14 = "C14 reliable messages delivered"
	finalC18 = "C18 no stale death at the end"
	finalC19 = "C19 still converged at the end"
)

// failf records a violation of check k (the first one counts).
func (c *cluster) failf(k check, format string, args ...any) {
	if v := os.Getenv("DST_TRACE_NOFAIL"); v != "" && checkName[k] != "" && strings.HasPrefix(checkName[k], v+" ") {
		c.h.Logf("memberlist: DST_TRACE_NOFAIL: %s: %s", checkName[k], fmt.Sprintf(format, args...))
		return // a trace: see how a failure goes on
	}
	if c.viol[k] == nil {
		c.viol[k] = fmt.Errorf(format, args...)
	}
}

// registerChecks registers every check of the cluster: one Always per
// check (cheap: it reads the violation recorded), then the Finals.
func (c *cluster) registerChecks(h *dsttest.Harness) {
	for k := range nCheck {
		h.Always(checkName[k], func() error {
			if k == C19 {
				c.checkGhosts()
			}
			return c.viol[k]
		})
	}
	h.Final(finalC14, func(*dst.World) error { return c.checkDelivery(h) })
	h.Final(finalC8, c.checkAccuracy)
	h.Final(finalC18, func(*dst.World) error { return c.endCheck(C18) })
	h.Final(finalC19, func(*dst.World) error { return c.endCheck(C19) })
}

// checkOf is the label ("C5") of the named check err is a failure of, or
// "".
func checkOf(err error) string {
	var inv *dsttest.InvariantError
	var fin *dsttest.FinalError
	name := ""
	if errors.As(err, &inv) {
		name = inv.Name
	} else if errors.As(err, &fin) {
		name = fin.Name
	}
	label, _, _ := strings.Cut(name, " ")
	return label
}
