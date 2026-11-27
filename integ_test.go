// Copyright IBM Corp. 2013, 2026
// SPDX-License-Identifier: MPL-2.0

package memberlist

import (
	"fmt"
	"log"
	"os"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
)

// CheckInteg will skip a test if integration testing is not enabled.
func CheckInteg(t *testing.T) {
	if !IsInteg() {
		t.SkipNow()
	}
}

// IsInteg returns a boolean telling you if we're in integ testing mode.
func IsInteg() bool {
	return os.Getenv("INTEG_TESTS") != ""
}

// Tests the memberlist by creating a cluster of 100 nodes
// and checking that we get strong convergence of changes.
func TestMemberlist_Integ(t *testing.T) {
	CheckInteg(t)

	num := 16
	var members []*Memberlist

	secret := []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	eventChRaw := make(chan NodeEvent, num)
	eventCh := dst.RecvOnly(eventChRaw)

	addr := "127.0.0.1"
	for i := range num {
		c := DefaultLANConfig()
		c.Name = fmt.Sprintf("%s:%d", addr, 12345+i)
		c.BindAddr = addr
		c.BindPort = 12345 + i
		c.ProbeInterval = 20 * time.Millisecond
		c.ProbeTimeout = 100 * time.Millisecond
		c.GossipInterval = 20 * time.Millisecond
		c.PushPullInterval = 200 * time.Millisecond
		c.SecretKey = secret
		c.Logger = log.New(os.Stderr, c.Name, log.LstdFlags)

		if i == 0 {
			c.Events = &ChannelEventDelegate{eventChRaw}
		}

		m, err := Create(c)
		if err != nil {
			t.Fatalf("unexpected err: %s", err)
		}
		defer func() {
			if err := m.Shutdown(); err != nil {
				t.Fatal(err)
			}
		}()

		members = append(members, m)

		if i > 0 {
			last := members[i-1]
			num, err := m.Join([]string{last.config.Name + "/" + last.config.Name})
			if num == 0 || err != nil {
				t.Fatalf("unexpected err: %s", err)
			}
		}
	}

	// Wait and print debug info
	breakTimer := theRealWorld().After(250 * time.Millisecond)
WAIT:
	for {
		{
			var sel1 int
			var sel1v1 NodeEvent
			dst.Select(theRealWorld(),
				dst.OnRecv(eventCh, func(v NodeEvent, _ bool) { sel1 = 1; sel1v1 = v }),
				dst.OnRecv(breakTimer, func(_ time.Time, _ bool) { sel1 = 2 }),
			)
			switch sel1 {
			case 1:
				e := sel1v1
				if e.Event == NodeJoin {
					t.Logf("[DEBUG] Node join: %v (%d)", *e.Node, members[0].NumMembers())
				} else {
					t.Logf("[DEBUG] Node leave: %v (%d)", *e.Node, members[0].NumMembers())
				}
			case 2:
				break WAIT
			default:
				panic("dstmigrate: no select case ran")
			}
		}
	}

	for idx, m := range members {
		got := m.NumMembers()
		if got != num {
			t.Errorf("bad num members at idx %d. Expected %d. Got %d.",
				idx, num, got)
		}
	}
}
