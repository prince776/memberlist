//go:build dstbugs

package memberlist

// S6 and #306 (DST.md 7, 17 A16): Members() and LocalNode() return
// pointers into the node map, which aliveNode rewrites under the node
// lock; a caller reading them races with it. Not a simulation test: the
// race detector on the real World.

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// TestMembersRace (DST_RACE=1; builds the package with -race, about a
// minute): the child test races upstream, and doesn't with fix-copy-nodes.
// Fails if: the race detector stays quiet upstream, or reports a race
// with the fix.
func TestMembersRace(t *testing.T) {
	if os.Getenv("DST_RACE") == "" {
		t.Skip("DST_RACE=1 to run")
	}
	run := func(bugs string) string {
		cmd := exec.Command("go", "test", "-race", "-tags", "dstbugs", "-count=1", "-run", "^TestMembersRaceChild$", ".")
		cmd.Env = append(append(os.Environ(), "DST_RACE_CHILD=1"), switchEnv(bugs)...)
		out, _ := cmd.CombinedOutput()
		return string(out)
	}
	if out := run(""); !strings.Contains(out, "DATA RACE") || !strings.Contains(out, "TestMembersRaceChild") {
		t.Errorf("upstream: no data race reported:\n%s", tail(out))
	}
	if out := run("fix-copy-nodes"); strings.Contains(out, "DATA RACE") || !strings.Contains(out, "ok") {
		t.Errorf("with fix-copy-nodes: %s", tail(out))
	}
}

func tail(s string) string {
	if len(s) > 3000 {
		return s[len(s)-3000:]
	}
	return s
}

// TestMembersRaceChild: two nodes on the loopback; b updates its meta
// over and over while a reads the Nodes Members() and LocalNode() hand
// out.
func TestMembersRaceChild(t *testing.T) {
	if os.Getenv("DST_RACE_CHILD") == "" {
		t.Skip("run by TestMembersRace")
	}
	conf := func(name string, meta *string) *Config {
		c := DefaultLocalConfig()
		c.Name, c.BindAddr, c.BindPort, c.AdvertisePort = name, "127.0.0.1", 0, 0
		c.GossipInterval = time.Millisecond
		c.LogOutput = discard{}
		c.Delegate = metaDelegate{meta}
		return c
	}
	ma, mb := "a", "b0"
	a, err := Create(conf("a", &ma))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Shutdown()
	b, err := Create(conf("b", &mb))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Shutdown()
	if _, err := b.Join([]string{a.LocalNode().Address()}); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 300 {
			mb = fmt.Sprintf("b%d", i) // the delegate's own field; read by b alone
			_ = b.UpdateNode(time.Second)
		}
	}()
	n := 0
	for {
		select {
		case <-done:
			t.Logf("%d reads", n)
			return
		default:
		}
		for _, m := range a.Members() {
			n += len(m.Address()) + len(m.Meta)
		}
		n += len(a.LocalNode().Meta)
	}
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }
