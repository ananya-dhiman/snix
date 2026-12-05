package limit

import "testing"

var test = Policy{Smoothing: 0.2, Min: 2, Max: 200, Floor: 0.5, Probe: 1.0}

// An idle backend must not earn capacity. Regression test for the
// failure where a limit climbs to Max while traffic is light — which
// is when it climbs fastest, and when nobody is looking.
func TestNoGrowthWhileIdle(t *testing.T) {
	const cur = 20
	if got := test.Next(cur, 1.0, 2); got != cur {
		t.Fatalf("limit grew from %v to %v at 2 in flight: an empty backend proves nothing about capacity", cur, got)
	}
	if got := test.Next(cur, 1.0, 15); got <= cur {
		t.Fatalf("limit did not grow at 15 in flight with no queueing: got %v", got)
	}
}

// A bad gradient must always be free to shrink, however idle the
// backend looks: "idle and still slow" is the one reading load cannot
// explain.
func TestShrinksEvenWhenIdle(t *testing.T) {
	const cur = 20
	if got := test.Next(cur, 0.3, 1); got >= cur {
		t.Fatalf("limit %v did not shrink on a 0.3 gradient: got %v", cur, got)
	}
}

// One step may not more than halve the limit, and may never leave
// [Min, Max].
func TestBounded(t *testing.T) {
	if got := test.Next(100, 0.0, 100); got < 50 {
		t.Fatalf("one update took the limit from 100 to %v; Floor should cap a single step", got)
	}
	for _, g := range []float64{0, 0.5, 1, 2} {
		for _, cur := range []float64{1, 2, 50, 200, 1000} {
			got := test.Next(cur, g, int(cur))
			if got < test.Min || got > test.Max {
				t.Fatalf("Next(%v, %v) = %v, outside [%v, %v]", cur, g, got, test.Min, test.Max)
			}
		}
	}
}

// The growth step has to exist at all. A gradient of exactly 1.0
// returns limit*1.0 without the Probe term, so the limit could only
// ever ratchet downward.
func TestProbeAllowsGrowth(t *testing.T) {
	noProbe := test
	noProbe.Probe = 0
	if got := noProbe.Next(20, 1.0, 20); got > 20 {
		t.Fatalf("expected no growth without Probe, got %v", got)
	}
	if got := test.Next(20, 1.0, 20); got <= 20 {
		t.Fatalf("Probe did not allow growth at gradient 1.0: got %v", got)
	}
}
