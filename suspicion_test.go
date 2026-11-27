// Copyright IBM Corp. 2013, 2025
// SPDX-License-Identifier: MPL-2.0

package memberlist

import (
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
)

func TestSuspicion_remainingSuspicionTime(t *testing.T) {
	cases := []struct {
		n        int32
		k        int32
		elapsed  time.Duration
		min      time.Duration
		max      time.Duration
		expected time.Duration
	}{
		{0, 3, 0, 2 * time.Second, 30 * time.Second, 30 * time.Second},
		{1, 3, 2 * time.Second, 2 * time.Second, 30 * time.Second, 14 * time.Second},
		{2, 3, 3 * time.Second, 2 * time.Second, 30 * time.Second, 4810 * time.Millisecond},
		{3, 3, 4 * time.Second, 2 * time.Second, 30 * time.Second, -2 * time.Second},
		{4, 3, 5 * time.Second, 2 * time.Second, 30 * time.Second, -3 * time.Second},
		{5, 3, 10 * time.Second, 2 * time.Second, 30 * time.Second, -8 * time.Second},
	}
	for i, c := range cases {
		remaining := remainingSuspicionTime(c.n, c.k, c.elapsed, c.min, c.max)
		if remaining != c.expected {
			t.Errorf("case %d: remaining %9.6f != expected %9.6f", i, remaining.Seconds(), c.expected.Seconds())
		}
	}
}

func TestSuspicion_Timer(t *testing.T) {
	const k = 3
	const min = 500 * time.Millisecond
	const max = 2 * time.Second

	type pair struct {
		from    string
		newInfo bool
	}
	cases := []struct {
		numConfirmations int
		from             string
		confirmations    []pair
		expected         time.Duration
	}{
		{
			0,
			"me",
			[]pair{},
			max,
		},
		{
			1,
			"me",
			[]pair{
				pair{"me", false},
				pair{"foo", true},
			},
			1250 * time.Millisecond,
		},
		{
			1,
			"me",
			[]pair{
				pair{"me", false},
				pair{"foo", true},
				pair{"foo", false},
				pair{"foo", false},
			},
			1250 * time.Millisecond,
		},
		{
			2,
			"me",
			[]pair{
				pair{"me", false},
				pair{"foo", true},
				pair{"bar", true},
			},
			810 * time.Millisecond,
		},
		{
			3,
			"me",
			[]pair{
				pair{"me", false},
				pair{"foo", true},
				pair{"bar", true},
				pair{"baz", true},
			},
			min,
		},
		{
			3,
			"me",
			[]pair{
				pair{"me", false},
				pair{"foo", true},
				pair{"bar", true},
				pair{"baz", true},
				pair{"zoo", false},
			},
			min,
		},
	}
	for i, c := range cases {
		ch := dst.MakeChan[time.Duration](theRealWorld(), 1)
		start := theRealWorld().Now()
		f := func(numConfirmations int) {
			if numConfirmations != c.numConfirmations {
				t.Errorf("case %d: bad %d != %d", i, numConfirmations, c.numConfirmations)
			}

			ch.Send(theRealWorld().Since(start))
		}

		// Create the timer and add the requested confirmations. Wait
		// the fudge amount to help make sure we calculate the timeout
		// overall, and don't accumulate extra time.
		s := newSuspicion(theRealWorld(), c.from, k, min, max, f)
		fudge := 25 * time.Millisecond
		for _, p := range c.confirmations {
			theRealWorld().Sleep(fudge)
			if s.Confirm(p.from) != p.newInfo {
				t.Fatalf("case %d: newInfo mismatch for %s", i, p.from)
			}
		}

		// Wait until right before the timeout and make sure the
		// timer hasn't fired.
		already := time.Duration(len(c.confirmations)) * fudge
		theRealWorld().Sleep(c.expected - already - fudge)
		{
			var sel1 int
			var sel1v1 time.Duration
			dst.Select(theRealWorld(),
				dst.OnRecv(ch, func(v time.Duration, _ bool) { sel1 = 1; sel1v1 = v }),
				dst.Default(func() { sel1 = 2 }),
			)
			switch sel1 {
			case 1:
				d := sel1v1
				t.Fatalf("case %d: should not have fired (%9.6f)", i, d.Seconds())
			case 2:
			default:
				panic("dstmigrate: no select case ran")
			}
		}

		// Wait through the timeout and a little after and make sure it
		// fires.
		theRealWorld().Sleep(2 * fudge)
		{
			var sel2 int
			dst.Select(theRealWorld(),
				dst.OnRecv(ch, func(_ time.Duration, _ bool) { sel2 = 1 }),
				dst.Default(func() { sel2 = 2 }),
			)
			switch sel2 {
			case 1:
			case 2:
				t.Fatalf("case %d: should have fired", i)
			default:
				panic("dstmigrate: no select case ran")
			}
		}

		// Confirm after to make sure it handles a negative remaining
		// time correctly and doesn't fire again.
		s.Confirm("late")
		theRealWorld().Sleep(c.expected + 2*fudge)
		{
			var sel3 int
			var sel3v1 time.Duration
			dst.Select(theRealWorld(),
				dst.OnRecv(ch, func(v time.Duration, _ bool) { sel3 = 1; sel3v1 = v }),
				dst.Default(func() { sel3 = 2 }),
			)
			switch sel3 {
			case 1:
				d := sel3v1
				t.Fatalf("case %d: should not have fired (%9.6f)", i, d.Seconds())
			case 2:
			default:
				panic("dstmigrate: no select case ran")
			}
		}
	}
}

func TestSuspicion_Timer_ZeroK(t *testing.T) {
	ch := dst.MakeChan[struct{}](theRealWorld(), 1)
	f := func(int) {
		ch.Send(struct{}{})
	}

	// This should select the min time since there are no expected
	// confirmations to accelerate the timer.
	s := newSuspicion(theRealWorld(), "me", 0, 25*time.Millisecond, 30*time.Second, f)
	if s.Confirm("foo") {
		t.Fatalf("should not provide new information")
	}

	{
		var sel4 int
		dst.Select(theRealWorld(),
			dst.OnRecv(ch, func(_ struct{}, _ bool) { sel4 = 1 }),
			dst.OnRecv(theRealWorld().After(50*time.Millisecond), func(_ time.Time, _ bool) { sel4 = 2 }),
		)
		switch sel4 {
		case 1:
		case 2:
			t.Fatalf("should have fired")
		default:
			panic("dstmigrate: no select case ran")
		}
	}
}

func TestSuspicion_Timer_Immediate(t *testing.T) {
	ch := dst.MakeChan[struct{}](theRealWorld(), 1)
	f := func(int) {
		ch.Send(struct{}{})
	}

	// This should underflow the timeout and fire immediately.
	s := newSuspicion(theRealWorld(), "me", 1, 100*time.Millisecond, 30*time.Second, f)
	theRealWorld().Sleep(200 * time.Millisecond)
	s.Confirm("foo")

	// Wait a little while since the function gets called in a goroutine.
	{
		var sel5 int
		dst.Select(theRealWorld(),
			dst.OnRecv(ch, func(_ struct{}, _ bool) { sel5 = 1 }),
			dst.OnRecv(theRealWorld().After(25*time.Millisecond), func(_ time.Time, _ bool) { sel5 = 2 }),
		)
		switch sel5 {
		case 1:
		case 2:
			t.Fatalf("should have fired")
		default:
			panic("dstmigrate: no select case ran")
		}
	}
}
