// Package limit is the concurrency-limit policy: given how slow a
// backend is relative to its own best, how many requests should it be
// allowed to hold at once.
//
// Deliberately a pure function with no state, no locks and no
// knowledge of where its inputs came from. backendinfo owns the
// latency data and the mutex guarding it; this package owns only the
// arithmetic. That split exists so the one piece of this milestone
// with no concurrency in it can be read, reasoned about and unit
// tested on its own — a controller is hard enough to trust without
// also wondering which lock was held when it ran.
//
// The idea, in one line: queueing inflates latency, and cooking
// cannot get faster, so any time above a backend's own best is time
// spent waiting rather than working. Measure that ratio and you know
// whether you have handed the backend more than it can hold —
// without ever asking it, and before anything fails.
//
// Ancestry: TCP Vegas, which infers congestion from RTT inflation
// rather than from packet loss, and Netflix's concurrency-limits,
// which applies the same trick to request concurrency. The
// difference here is vantage point: Netflix measures a service from
// inside itself, where there is one kind of work. Snix measures other
// people's backends from outside, across several routes, while
// already using the same latency numbers to decide where traffic
// goes. Those two facts are why the gradient fed in here is computed
// per route and combined (see backendinfo.Gradient), and why
// Smoothing is small.
package limit

import "math"

// Policy is the controller's tuning. All five numbers are measured,
// not reasoned — same rule as the hedge threshold.
type Policy struct {
	// Smoothing is how much of each update is the newly computed
	// value, 0..1. Small means slow.
	//
	// This is the knob that keeps the controller from fighting the
	// router. Score reacts to every single request; if the limit did
	// too, the two would chase each other: backend slows, Score
	// diverts traffic AND the limit shrinks, so the backend empties
	// and gets fast, so Score floods it again AND the limit grows,
	// so it slows. Both corrections are individually right and land
	// at the same instant, which makes the combined correction twice
	// what either intended. Braking with two feet.
	//
	// The fix is not to weaken either one, it is to separate their
	// timescales: routing stays twitchy, capacity drifts.
	Smoothing float64

	// Min is the floor. Never 0: a limit of 0 means the backend is
	// out of rotation, and deciding that is healthcheck's job, not
	// this controller's. If a backend is so slow that the floor
	// hurts, it is failing, and probation is the mechanism that owns
	// failing.
	Min float64

	// Max is the ceiling. Without one, a fast backend's limit grows
	// without bound, which is the same thing as having no limit —
	// and it grows fastest precisely when traffic is light, so the
	// ceiling is nowhere to be seen until a burst arrives.
	Max float64

	// Floor is the lowest gradient a single update may act on,
	// typically 0.5, so one catastrophic sample cannot more than
	// halve the limit in one step. The controller is allowed to be
	// wrong; it is not allowed to be wrong all at once.
	Floor float64

	// Probe is how much headroom to add on top of the scaled limit,
	// as a multiple of sqrt(limit). It is the latency-versus-
	// throughput dial, and the only reason the limit can rise at all.
	//
	// Without headroom the limit can only ever fall. A gradient of
	// exactly 1.0 (no queueing at all) returns limit * 1.0 — the
	// same number — so a backend that is comfortably keeping up
	// never earns more capacity and the limit ratchets downward
	// forever. The headroom is what lets it climb, and sqrt rather
	// than a constant so a limit of 4 probes by 2 and a limit of 100
	// probes by 10: the bigger the limit, the less a single extra
	// slot tells you.
	//
	// Its size also fixes where the limit settles, since growth
	// cancels shrink when limit*g + Probe*sqrt(limit) = limit, i.e.
	// g = 1 - Probe/sqrt(limit). So Probe is precisely how much
	// queueing the controller is willing to live with.
	//
	// Swept 28 Nov 2026 on a 16-worker/4-worker pool at 2,000 req/s:
	//
	//	probe  goodput   limits (b1/b2)
	//	0.25     992/s   11 / 6
	//	0.5    1,398/s   17 / 7
	//	1.0    1,386/s   19 / 9
	//	2.0    1,366/s   21 / 16
	//	4.0    1,384/s   63 / 62   (p99 253ms -> 432ms)
	//
	// Goodput plateaus from 0.5 upward, so nothing is bought by going
	// looser; below it, 29% of goodput is lost for no latency gain.
	// The interesting failure is at the top: by 4.0 the two backends
	// settle at 63 and 62 — the probe term swamps the capacity signal
	// and the controller stops telling a 16-worker backend from a
	// 4-worker one, which is the entire thing it exists to do. A dial
	// that is too generous does not merely relax the limit, it
	// deletes the measurement.
	Probe float64
}

// Default holds the numbers the benchmarks chose. Probe is measured
// (see its doc for the sweep); Smoothing, Min, Max and Floor are
// still guesses and are flagged as such — they need the same
// treatment Probe and the hedge threshold got.
var Default = Policy{Smoothing: 0.2, Min: 2, Max: 200, Floor: 0.5, Probe: 0.5}

// Next returns the backend's new concurrency limit.
//
//   - current is the limit in force now.
//   - gradient is bestTime/currentTime for the most congested route on
//     this backend: 1.0 means no queueing detected, 0.25 means three
//     quarters of the observed time is queueing.
//   - outstanding is how many requests the backend is holding right
//     now, which decides whether growth is justified.
//
// Steps, in the order they have to happen: clamp, compute, gate
// growth, smooth, clamp again.
func (p Policy) Next(current, gradient float64, outstanding int) float64 {
	if current < p.Min {
		current = p.Min
	}

	// Above 1.0 is not "extra fast", it is a new best time, and that
	// belongs in the min window rather than here — acting on it would
	// let one unusually quick sample inflate the limit. Below Floor is
	// a step too large to take in one go: the controller is allowed to
	// be wrong, it is not allowed to be wrong all at once.
	if gradient > 1 {
		gradient = 1
	}
	if gradient < p.Floor {
		gradient = p.Floor
	}

	candidate := current*gradient + p.Probe*math.Sqrt(current)

	// An empty backend proves nothing about capacity. At 2 in flight
	// under a limit of 20 there is no queueing to detect, so the
	// gradient reads 1.0 and candidate comes back above current — and
	// the limit would climb to Max fastest precisely when traffic is
	// lightest and nobody is looking, until a burst discovers there
	// was no limit after all.
	//
	// Gates growth only. A bad gradient must always be free to shrink,
	// however idle the backend looks, because "idle and still slow" is
	// the one reading that cannot be explained by load.
	// Gated against the *enforced* limit, not the fractional one.
	// current is a float because the controller moves it in fractions
	// of a slot, but what actually limits traffic is max(1,
	// floor(current)) — so outstanding can never exceed that, and
	// comparing against current/2 creates a dead zone where growth is
	// impossible. At current = 2.141 the enforced limit is 2, so
	// outstanding caps at 2 while the gate demands more than 1.07:
	// a backend sitting at 1 in flight is refused growth forever.
	//
	// That dead zone lives exactly where every backend now starts,
	// since the adaptive limit seeds at Min and grows, so this froze
	// every limit at the floor. Found by the controller test the
	// moment the seed was lowered; invisible beforehand because a
	// high seed starts well clear of it.
	enforced := math.Floor(current)
	if enforced < 1 {
		enforced = 1
	}
	if candidate > current && float64(outstanding) < enforced/2 {
		return current
	}

	// Smoothing is what keeps this controller from fighting Score.
	// Both read latency; if both reacted at full strength per request,
	// every correction would land doubled. Routing stays twitchy, this
	// drifts.
	next := current*(1-p.Smoothing) + candidate*p.Smoothing

	if next < p.Min {
		next = p.Min
	}
	if next > p.Max {
		next = p.Max
	}
	return next
}
