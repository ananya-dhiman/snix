package backendinfo

import (
	"testing"
	"time"

	"snix/proxy/limit"
)

func adaptive(maxConn int) *BackendInfo {
	b := New()
	b.Mode = LimitAdaptive
	b.MaxConn = maxConn
	b.Policy = limit.Policy{Smoothing: 0.2, Min: 2, Max: 200, Floor: 0.5, Probe: 1.0}
	return b
}

// feed drives n requests of the given latency through one route,
// sleeping between batches so the rtt windows actually close.
func feed(b *BackendInfo, route string, latency time.Duration, windows, perWindow int) {
	for w := 0; w < windows; w++ {
		for i := 0; i < perWindow; i++ {
			b.Acquire("b1")
			b.Record("b1", route, latency)
		}
		time.Sleep(rttWindow + 20*time.Millisecond)
		// One more sample to actually trip the window-closed check,
		// which runs on arrival rather than on a timer.
		b.Acquire("b1")
		b.Record("b1", route, latency)
	}
}

// Regression test for the first wrong version of the controller: the
// baseline was a windowed minimum and the current value a smoothed
// mean, so on a jittery route the ratio sat near min/mean — 0.4 on a
// 5ms +/- 3ms route — and the controller throttled a pool that had
// nothing queueing on it at all.
func TestGradientIsOneOnJitteryQueueFreeTraffic(t *testing.T) {
	b := adaptive(16)
	for w := 0; w < 6; w++ {
		for i := 0; i < 40; i++ {
			// 2..8ms, mean 5ms: pure jitter, no queueing anywhere.
			ms := 2 + float64(i%7)
			b.Acquire("b1")
			b.Record("b1", "/cheap", time.Duration(ms*float64(time.Millisecond)))
		}
		time.Sleep(rttWindow + 20*time.Millisecond)
	}
	b.Acquire("b1")
	b.Record("b1", "/cheap", 5*time.Millisecond)

	g, ok := b.Gradient("b1")
	if !ok {
		t.Fatalf("no gradient after 240 samples: %s", b.Debug("b1"))
	}
	if g < 0.85 {
		t.Fatalf("gradient %.2f on queue-free jittery traffic (want ~1.0): the controller is comparing two different statistics. %s", g, b.Debug("b1"))
	}
}

// Regression test for the second wrong version: the limit was updated
// on every completed request while rtt only changed once per window,
// so a single measurement was applied hundreds of times and the limit
// swung between Min and Max inside one window. The limit must move at
// most once per closed window.
func TestLimitMovesOncePerWindow(t *testing.T) {
	b := adaptive(16)

	// Warm up so a gradient exists at all.
	feed(b, "/cheap", 5*time.Millisecond, 3, 20)

	before := b.Limit("b1")
	// A whole window's worth of identical samples, no window boundary
	// crossed: the limit must not budge.
	for i := 0; i < 500; i++ {
		b.Acquire("b1")
		b.Record("b1", "/cheap", 5*time.Millisecond)
	}
	if after := b.Limit("b1"); after != before {
		t.Fatalf("limit moved %d -> %d on 500 requests inside one window: one measurement is being applied once per request", before, after)
	}
}

// The whole point: a limit that starts well below the right answer
// has to walk up to it, and the walk has to stop.
//
// Modelled with real concurrency held at the limit, because the growth
// gate deliberately refuses to raise a limit that is not being
// exercised — a driver that acquires and releases one request at a
// time will correctly never move the limit at all.
func TestGrowsToTheKneeAndStops(t *testing.T) {
	// The seed argument is ignored for adaptive limits, which always
	// start at Policy.Min and grow; see limitValue.
	b := adaptive(3)

	// Service time: 5ms of work, plus 1ms of queueing for every unit
	// of concurrency above 8. So 8 is the knee.
	service := func(concurrency int) time.Duration {
		ms := 5.0
		if concurrency > 8 {
			ms += float64(concurrency - 8)
		}
		return time.Duration(ms * float64(time.Millisecond))
	}

	held := 0
	var trail []int
	for w := 0; w < 80; w++ {
		lim := b.Limit("b1")
		for i := 0; i < 12; i++ {
			for held < lim { // keep the backend genuinely busy
				b.Acquire("b1")
				held++
			}
			b.Record("b1", "/cheap", service(held))
			held--
		}
		time.Sleep(rttWindow + 10*time.Millisecond)
		for held < lim {
			b.Acquire("b1")
			held++
		}
		b.Record("b1", "/cheap", service(held))
		held--
		trail = append(trail, b.Limit("b1"))
	}

	final := b.Limit("b1")
	t.Logf("limit trail: %v", trail)
	t.Logf("final=%d %s", final, b.Debug("b1"))

	if final <= 3 {
		t.Fatalf("limit never climbed off the floor: got %d (growth gate dead zone?)", final)
	}
	if final > 40 {
		t.Fatalf("limit ran away past the knee of 8: got %d", final)
	}
}

// Regression test for the *second* wrong version of the controller,
// and the one the rest of this file cannot catch.
//
// Making both sides of the ratio a minimum does fix the jitter
// problem, so TestGradientIsOneOnJitteryQueueFreeTraffic passes
// either way — the suite could not tell the correct implementation
// from the broken one. What separates them is *partial* queueing,
// which is the normal case: some requests wait, some find a free
// worker immediately. The minimum is by definition one of the ones
// that did not wait, so it does not move; the mean does.
//
// Modelled as 70% of requests at the unqueued latency and 30% badly
// delayed. A minimum-based gradient reads ~1.0 here and sees nothing
// wrong at all.
func TestGradientFallsOnPartialQueueing(t *testing.T) {
	b := adaptive(16)

	sample := func(ms float64) {
		b.Acquire("b1")
		b.Record("b1", "/cheap", time.Duration(ms*float64(time.Millisecond)))
	}

	// Establish the baseline on genuinely queue-free, jittery traffic.
	for w := 0; w < 4; w++ {
		for i := 0; i < 40; i++ {
			sample(2 + float64(i%7)) // 2..8ms
		}
		time.Sleep(rttWindow + 20*time.Millisecond)
	}
	sample(5)

	base, ok := b.Gradient("b1")
	if !ok || base < 0.85 {
		t.Fatalf("baseline not established: gradient=%.2f ok=%v %s", base, ok, b.Debug("b1"))
	}

	// Now queue 30% of the traffic. Same jitter on the fast ones, so
	// the window minimum barely moves.
	for w := 0; w < 4; w++ {
		for i := 0; i < 40; i++ {
			if i%10 < 3 {
				sample(50) // queued behind other work
			} else {
				sample(2 + float64(i%7)) // straight to a free worker
			}
		}
		time.Sleep(rttWindow + 20*time.Millisecond)
	}
	sample(5)

	g, ok := b.Gradient("b1")
	if !ok {
		t.Fatalf("gradient disappeared: %s", b.Debug("b1"))
	}
	if g > 0.6 {
		t.Fatalf("gradient %.2f with 30%% of requests queueing (want well under 1.0): the controller is reading a statistic that cannot see a partial queue. %s", g, b.Debug("b1"))
	}
	t.Logf("baseline %.2f -> %.2f under partial queueing. %s", base, g, b.Debug("b1"))
}

// A backend back from dead must be a cold start: limit at the floor,
// no route data — but its in-flight count untouched, because requests
// sent before the reset still have to release their slots.
func TestResetIsAColdStartThatKeepsInFlight(t *testing.T) {
	b := adaptive(16)
	feed(b, "/cheap", 5*time.Millisecond, 2, 10)
	b.mu.Lock()
	b.limits["b1"] = 12 // as if it had grown before it died
	b.mu.Unlock()

	b.Acquire("b1") // one request still in flight across the reset

	b.Reset("b1")

	if got := b.Limit("b1"); got != 2 {
		t.Fatalf("limit after Reset = %d, want the floor 2", got)
	}
	if !b.Stale("b1", "/cheap") {
		t.Fatalf("route cell survived Reset: %s", b.Debug("b1"))
	}
	if got := b.outstanding["b1"]; got != 1 {
		t.Fatalf("Reset touched outstanding: %d, want 1", got)
	}

	b.Record("b1", "/cheap", 5*time.Millisecond) // the in-flight one finishes
	if got := b.outstanding["b1"]; got != 0 {
		t.Fatalf("outstanding after release = %d, want 0 (negative means Reset zeroed it)", got)
	}
}
