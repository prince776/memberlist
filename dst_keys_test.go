package memberlist

import (
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
)

// The key rollouts (DST.md 20, A8), in a quarter of the seeds, in three
// stages fitted into the fault phase:
//   - rotate (seeds with encryption on), as Consul and Serf roll a new key
//     node by node, live: InstallKey(k1), then UseKey(k1), then
//     RemoveKey(k0). Each agent applies a stage to its own process within
//     a quarter of the stage's span; a process booted mid-rollout starts
//     with the stage's keyring, as configuration management would give it.
//   - enable (seeds without), Consul's documented procedure, each stage a
//     rolling restart: a keyring with GossipVerifyIncoming and
//     GossipVerifyOutgoing off, then outgoing on, then incoming on.
//
// Once every running process is at the last stage, an intruder that holds
// only what the cluster no longer accepts (k0; no key at all, for enable)
// joins every node, on and on: C22 is that no node ever holds it.
var (
	key0 = []byte("0123456789abcdef") // the seed's SecretKey (knobs.config)
	key1 = []byte("fedcba9876543210")
)

const intruderIP, intruderName = "10.0.3.1", "intruder"

// keyConfig sets a booting process's keys for the rollout's stage.
func (c *cluster) keyConfig(conf *Config, stage int) {
	switch c.k.keys {
	case "rotate":
		ring := map[int][][]byte{0: {key0}, 1: {key0, key1}, 2: {key1, key0}, 3: {key1}}[stage]
		kr, err := NewKeyring(ring, ring[0])
		if err != nil {
			panic(err)
		}
		conf.SecretKey, conf.Keyring = nil, kr
	case "enable":
		if stage == 0 {
			return
		}
		kr, err := NewKeyring(nil, key1)
		if err != nil {
			panic(err)
		}
		conf.SecretKey, conf.Keyring = nil, kr
		conf.GossipVerifyOutgoing = stage >= 2
		conf.GossipVerifyIncoming = stage >= 3
	}
}

// startKeys runs the rollout and the intruder (when the seed draws one).
func (c *cluster) startKeys(h *dsttest.Harness) {
	if c.k.keys == "" {
		return
	}
	h.Go(func(w *dst.World) {
		span := c.faultFor * 8 / 10 / 3
		w.Sleep(c.faultFor / 10)
		for stage := 1; stage <= 3; stage++ {
			c.keyStage = stage
			if c.k.keys == "enable" {
				// A rolling restart: each running node's process in turn.
				gap := span / time.Duration(len(c.nodes)+1)
				for _, nd := range c.nodes {
					if nd.m.Dead() || nd.shut || nd.m.Paused() {
						continue // it boots into the stage when it comes back
					}
					nd.m.Kill()
					nd.m.Restart()
					w.Sleep(gap)
				}
			} else {
				w.Sleep(span)
			}
		}
		h.Sometimes("key rollout: " + c.k.keys + " done")
		for !c.keysApplied() {
			if h.Phase() != dsttest.Faulty {
				// A process the rollout missed (down or paused when its turn
				// came, and not restarted since) is still at an earlier
				// stage when the faults end: no intruder (hunt seeds 62, 85,
				// whose driver waited past the run).
				h.Sometimes("key rollout unfinished when the faults ended")
				return
			}
			if c.k.keys == "enable" {
				for _, nd := range c.nodes { // stragglers: restart them into the last stage
					if !nd.m.Dead() && !nd.shut && !nd.m.Paused() && nd.agent != nil && nd.agent.keyStage < 3 {
						nd.m.Kill()
						nd.m.Restart()
					}
				}
			}
			w.Sleep(50 * time.Millisecond)
		}
		c.keysDone = true
	})
	h.Machine(intruderIP, func(w *dst.World) {
		conf := c.k.config(w, intruderName, intruderIP, 0)
		conf.SecretKey = nil
		if c.k.keys == "rotate" {
			conf.SecretKey = key0
		}
		for !c.keysDone {
			w.Sleep(100 * time.Millisecond)
		}
		if c.k.tcpOnly {
			t, err := newTCPTransport(w, intruderIP, dstPort, c.k.packetTimeout())
			if err != nil {
				h.Failf("intruder: tcp transport: %v", err)
				return
			}
			conf.Transport = t
		}
		m, err := Create(conf)
		if err != nil {
			h.Failf("intruder: create: %v", err)
			return
		}
		for !m.hasShutdown() {
			if n, _ := m.Join(c.memberAddrs()); n == 0 {
				h.Sometimes("the intruder was refused")
			}
			w.Sleep(time.Duration(float64(time.Second) * c.k.scale))
		}
	}, dsttest.NeverCrash)
}

// keysApplied reports whether every running process is at the last stage.
func (c *cluster) keysApplied() bool {
	for _, nd := range c.nodes {
		if nd.m.Dead() || nd.shut {
			continue
		}
		if nd.agent == nil || nd.agent.keyStage < 3 {
			return false
		}
	}
	return true
}

// applyKeys is a rotate seed's agent side: it brings its own process's
// keyring up to the cluster's stage, a stage at a time, each within a
// quarter of a stage's span.
func (c *cluster) applyKeys(w *dst.World, a *agent) {
	if c.k.keys != "rotate" {
		return
	}
	span := c.faultFor * 8 / 10 / 3
	w.GoNamed("keys", func() {
		for !a.ml.hasShutdown() {
			if a.keyStage >= c.keyStage {
				w.Sleep(50 * time.Millisecond)
				continue
			}
			w.Sleep(time.Duration(w.Rand().Int64N(int64(span/4) + 1)))
			kr := a.ml.config.Keyring
			var err error
			switch a.keyStage + 1 {
			case 1:
				err = kr.AddKey(key1)
			case 2:
				err = kr.UseKey(key1)
			case 3:
				err = kr.RemoveKey(key0)
			}
			if err != nil {
				c.h.Failf("%s: key stage %d: %v", a.nd.name, a.keyStage+1, err)
				return
			}
			a.keyStage++
			if a.keyStage == 3 {
				c.h.Sometimes("a node removed the old key")
			}
		}
	})
}
