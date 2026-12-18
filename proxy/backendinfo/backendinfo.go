// Package backendinfo tracks what Snix has observed about each
// backend from real traffic: how many requests are in flight, and how
// slow each route has recently been on each backend (the latency
// cache). Score combines both into the number Handler ranks healthy
// backends by.
package backendinfo

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"snix/proxy/limit"
)

// coldProbeInterval is how long a backend with no successful sample
// stays scored at +Inf before one request is let through to re-test
// it. Matches healthcheck's dead-backend cooldown — same idea, one
// layer down.
const coldProbeInterval = 10 * time.Second

// rttWindow and noLoadWindow are the controller's two timescales.
//
// rttWindow is how long one "current latency" measurement collects
// before it counts. The measurement is the window's *mean*, and the
// baseline it is compared against is the best mean seen recently —
// the same statistic on both sides of the ratio. That sounds obvious
// and it took two wrong versions to arrive at, both measured on
// 28 Nov 2026 and both worth keeping:
//
//  1. Baseline = windowed minimum, current = smoothed mean. Different
//     statistics of the same distribution, so the ratio sat below 1
//     with nothing queueing anywhere: on a 5ms +/- 3ms route the
//     minimum is near 2ms and the mean near 5ms, giving gradient 0.4
//     on an idle backend. The controller read jitter as permanent
//     congestion and throttled a healthy pool to a quarter of its
//     capacity — stably, settling at the equilibrium of
//     limit*g + sqrt(limit) = limit, i.e. 1/(1-g)^2 = 5.4 for
//     g = 0.57. A confident, repeatable, wrong answer: goodput
//     881 req/s where a hand-set limit got 2,156.
//
//  2. Both sides the minimum. This does cancel the jitter, and it
//     destroys the sensitivity, because the minimum is by definition
//     the one request that did not queue. At 20 in flight on 16
//     workers the fastest request still finds a free worker
//     instantly, so the minimum does not move while the mean climbs.
//     The limit therefore kept growing until even the luckiest
//     request had to wait — in practice to Policy.Max, 200, on a pool
//     of 32 workers, while reporting gradient 1.00.
//
// The mean moves as soon as *some* requests queue, which is the
// earliest point at which there is anything to react to. The jitter
// cancels because it is a mean on both sides. Lesson worth more than
// the code: a ratio of two statistics only means something if they
// are the same statistic, and which statistic decides what the
// controller can see.
//
// The window length also sets the controller's clock, since the limit
// is updated once per completed window (see Record). 200ms gives five
// updates a second, so with Policy.Smoothing at 0.2 the limit has a
// time constant near a second — fast enough to converge inside a
// benchmark step, slow enough to stay well behind Score.
const rttWindow = 200 * time.Millisecond

// rttWindowMin is how many samples a window needs before its mean
// counts. One or two requests is a coin toss, not a measurement, and
// acting on it at low traffic would move the limit on noise.
const rttWindowMin = 3

// noLoadWindow is how long the no-queueing baseline may go without
// improving before it is allowed to rise.
//
// Improvements are taken immediately: a faster window is simply a
// better estimate of "no queueing", and taking it at once is what
// makes the controller stable under sustained overload — shedding
// makes the admitted requests fast, the baseline follows them down,
// and the limit settles where admitted traffic runs at roughly its
// unqueued latency.
//
// Rises are rate-limited to this interval, which is the only reason
// the baseline can track a backend that has genuinely and permanently
// got slower (colder cache, bigger dataset, a dependency that
// regressed). Without it the baseline would be a best-ever time the
// backend can no longer reach, every sample would read as congestion,
// and the limit would sit on its floor forever — confidently
// throttling a backend that is simply doing more work than it used
// to.
const noLoadWindow = 10 * time.Second

// LimitMode selects which concurrency limit Full and Acquire enforce.
//
// All three exist for the benchmark, and none of them is scaffolding:
// Off is the pre-admission behaviour every earlier number was
// recorded against, Fixed is the hand-tuned comparator the adaptive
// version has to beat, and Adaptive is the thing being built. The
// claim "adaptive finds the right limit without being told" is only
// meaningful next to a hand-tuned limit that was told.
type LimitMode int

const (
	// LimitOff admits everything, as Snix did before admission
	// control. Keeps every pre-milestone benchmark reproducible.
	LimitOff LimitMode = iota

	// LimitFixed enforces MaxConn, the same number for every backend.
	LimitFixed

	// LimitAdaptive enforces a per-backend limit derived from that
	// backend's own latency, starting from MaxConn.
	LimitAdaptive
)

type routeStat struct {
	ewma        float64 // ms, peak EWMA
	samples     int
	lastUpdated time.Time // set in Record; Score treats an old cell as cold too

	// --- inputs to the concurrency controller only. Score never
	// reads these; the controller never reads ewma. ---
	//
	// Kept apart from ewma because ewma is deliberately the wrong
	// shape for a controller. ewma is a *peak* estimate: Record jumps
	// it straight up on any slow sample, which is correct for routing
	// (flinch away from a stall this instant) and poison for setting
	// capacity, where a single GC pause would halve the limit.

	// rtt is the most recently completed window's mean: "how long this
	// route is taking right now". curSum, curN and curStart track the
	// window still being filled.
	rtt      float64
	curSum   float64
	curN     int
	curStart time.Time

	// noLoad is the best rtt seen recently: "how long this route takes
	// with nothing queueing". noLoadAt stamps when it was last set,
	// which is what rate-limits its rise (see noLoadWindow).
	noLoad   float64
	noLoadAt time.Time

	// instrumentation: what the last completed window actually held.
	lastN    int
	lastMax  float64
	lastSpan time.Duration
	curMax   float64
}

type BackendInfo struct {
	mu sync.Mutex

	outstanding  map[string]int
	routeLatency map[string]map[string]*routeStat
	attempts     map[string]int // ever tried at all, regardless of outcome

	// PerRoute selects what a latency cell is keyed by. True (the
	// default) keeps one EWMA per (backend, route); false collapses
	// every route into one EWMA per backend, which is the naive
	// comparator the route-scoring benchmark measures against.
	//
	// Set once at startup from proxy/main.go's -per-route flag, before
	// any request is served, and never written again.
	PerRoute    bool
	lastAttempt map[string]time.Time // when it was last given a request, successful or not

	// Mode selects which limit is enforced. Set once at startup.
	Mode LimitMode

	// Policy tunes the adaptive controller. Ignored unless Mode is
	// LimitAdaptive. Set once at startup.
	Policy limit.Policy

	// limits is each backend's current adaptive limit, as a float
	// because the controller moves it fractionally — rounding every
	// update to an int would make Smoothing below ~1/limit round
	// straight back to where it started, so a slow controller would
	// simply never move at all.
	//
	// guard: b.mu, same as every other map here. That is the whole
	// reason the limit lives in this struct rather than in limit or
	// admit: Acquire has to read the limit and increment the count
	// without anything happening in between.
	limits map[string]float64

	// MaxConn is the per-backend in-flight ceiling. It lives here, not
	// in admit, because the check ("is it full?") and the increment
	// ("it is now one fuller") have to happen inside one hold of b.mu —
	// see Acquire. Zero means unlimited: admission control off, and
	// every pre-admission benchmark reproducible unchanged.
	//
	// Published once by admit.New at startup, before any request is
	// served, and never written again.
	MaxConn int

	// OnRelease is called once each time a slot is freed, so admit can
	// wake a waiter. Nil when admission control is off.
	//
	// Called with b.mu NOT held. The hook runs on the goroutine of the
	// request that just finished, and what it wakes will immediately
	// try to Acquire — which takes b.mu. sync.Mutex is not reentrant,
	// so invoking this under the lock is a deadlock waiting for the
	// scheduler to oblige. Record, Fail and Abandon therefore unlock
	// explicitly before calling it instead of using defer.
	OnRelease func()
}

func New() *BackendInfo {
	return &BackendInfo{
		outstanding:  make(map[string]int),
		routeLatency: make(map[string]map[string]*routeStat),
		attempts:     make(map[string]int),
		lastAttempt:  make(map[string]time.Time),
		limits:       make(map[string]float64),
		PerRoute:     true,
	}
}

// key is the latency-cache key for a route. With PerRoute off every
// route collapses onto one cell per backend, so the recorded EWMA is a
// single all-traffic number — a backend that happens to receive the
// expensive routes then reads as slow even when it is identical
// hardware, which is the false positive per-route keying removes.
func (b *BackendInfo) key(route string) string {
	if b.PerRoute {
		return route
	}
	return ""
}

// Fail marks the request finished without touching the latency
// estimate. Call after RoundTrip returns an error (connect/timeout/
// reset), instead of Record — a fast failure (e.g. connection
// refused) must not look like a fast, healthy response to Score.
//
// One of three release sites — Record, Fail, Abandon. Every path out
// of a request must reach exactly one of them, or the slot leaks and
// the backend reads one fuller forever.
func (b *BackendInfo) Fail(backendID string) {
	b.mu.Lock()
	b.outstanding[backendID]--
	hook := b.OnRelease
	b.mu.Unlock()
	if hook != nil {
		hook()
	}
}

// Record marks the request finished and updates the (backend, route)
// latency cell. Call after RoundTrip returns.
//
// Releases the slot Acquire reserved. One of exactly three release
// sites — Record, Fail, Abandon — and every path out of a request
// must hit exactly one of them, or the backend leaks capacity until
// it reads as permanently full.
//
// The busiest method here: it is a release site, it updates the two
// latency estimates (the peak EWMA that Score ranks on and the calm
// one the controller reads), it maintains the no-queueing baseline
// window, and it moves the limit. The one thing it must not do is
// call OnRelease under the lock — see that field.
func (b *BackendInfo) Record(backendID, route string, latency time.Duration) {
	b.mu.Lock()
	route = b.key(route)
	b.outstanding[backendID]--

	perBackend, ok := b.routeLatency[backendID]
	if !ok {
		perBackend = make(map[string]*routeStat)
		b.routeLatency[backendID] = perBackend
	}

	stat, ok := perBackend[route]
	if !ok {
		stat = &routeStat{} // ewma: 0, samples: 0
		perBackend[route] = stat
	}

	// Microseconds, not Milliseconds: the latter returns an int64 and
	// truncates. Below 1ms every sample would round to 0, the EWMA
	// would settle at 0, and Score = 0 * (outstanding + 1) = 0 would
	// annihilate the in-flight term for every backend at once —
	// leaving Decide's strict < to pick whichever backend reg.All()
	// happened to list first. Above 1ms it was a silent downward bias
	// of up to a millisecond.
	ms := float64(latency.Microseconds()) / 1000
	now := time.Now()

	// The routing estimate: peak. Jump up instantly, decay down slowly.
	if ms > stat.ewma {
		stat.ewma = ms
	} else {
		stat.ewma = stat.ewma*0.9 + ms*0.1 // decay slowly
	}

	stat.samples++
	stat.lastUpdated = now

	// Whether this backend is busy enough that a latency measurement
	// taken now says more about queueing than about the backend. Read
	// before the window update because the baseline's rise path needs
	// it; see the switch below.
	saturated := false
	if lim := b.limitFor(backendID); lim > 0 {
		saturated = b.outstanding[backendID]*2 >= lim
	}

	// The controller's measurement: this window's mean. See rttWindow
	// for why a mean and not a minimum, and what each wrong choice
	// cost.
	if stat.curStart.IsZero() {
		stat.curSum, stat.curN, stat.curStart, stat.curMax = ms, 1, now, ms
	} else {
		stat.curSum += ms
		stat.curN++
		if ms > stat.curMax {
			stat.curMax = ms
		}
	}

	// A window counts once it is both old enough and populated
	// enough. Either alone is insufficient: too few samples and the
	// mean is noise, too short a span and a lucky burst looks like
	// capacity that is not there.
	if now.Sub(stat.curStart) >= rttWindow && stat.curN >= rttWindowMin {
		stat.rtt = stat.curSum / float64(stat.curN)
		stat.lastN, stat.lastMax, stat.lastSpan = stat.curN, stat.curMax, now.Sub(stat.curStart)

		// Improvements land at once; rises wait for noLoadWindow AND
		// for the backend to be quiet enough that the measurement
		// means anything.
		//
		// The asymmetry is the controller's stability: shedding makes
		// admitted requests faster, the baseline follows them down
		// immediately, and the limit settles where admitted traffic
		// runs at roughly its unqueued latency.
		//
		// The saturation gate on the rise is what stops the opposite
		// runaway, and it is not theoretical — it was measured on
		// 28 Nov 2026. Without it, a backend under sustained overload
		// re-baselines to its own congested latency every
		// noLoadWindow, so the gradient returns to 1.0, so the limit
		// grows, so it congests harder, so the next baseline is worse
		// still. One backend walked to Policy.Max (200) on a pool of
		// 16 workers while serenely reporting gradient 1.00.
		//
		// "No queueing" is only observable when there is no queue, so
		// the baseline may only be revised upward on evidence
		// collected while the backend was not saturated. Same
		// trustworthiness test Policy.Next uses to gate growth,
		// for the same reason.
		switch {
		case stat.noLoad == 0, stat.rtt < stat.noLoad:
			stat.noLoad, stat.noLoadAt = stat.rtt, now
		case now.Sub(stat.noLoadAt) > noLoadWindow && !saturated:
			stat.noLoad, stat.noLoadAt = stat.rtt, now
		}

		stat.curSum, stat.curN, stat.curStart, stat.curMax = 0, 0, time.Time{}, 0

		// Capacity, from latency — exactly once per completed window,
		// because that is how often there is anything new to say.
		//
		// This was originally called on every completed request, with
		// a comment claiming Policy.Smoothing supplied the slowness.
		// That was wrong, and measurably so (28 Nov 2026). Smoothing
		// only slows the controller down if each update carries new
		// information. rtt changes once per rttWindow, so running the
		// update per request applied one measurement ~1,000 times,
		// each step moving the limit a fifth of the way to the same
		// target: not damping, amplification by the arrival rate.
		//
		// The limit did not converge, it oscillated between
		// Policy.Min and Policy.Max within a single window — and the
		// 5-second metrics log, sampling an oscillation, reported a
		// stable-looking 4. The backends told the truth only because
		// they were asked to count their own concurrency: peak=200
		// against a proxy that believed 4.
		//
		// Lesson: a controller's update rate must be the rate its
		// input changes, not the rate its caller happens to run at.
		if b.Mode == LimitAdaptive {
			if g, ok := b.gradient(backendID); ok {
				b.limits[backendID] = b.Policy.Next(
					b.limitValue(backendID), g, b.outstanding[backendID])
			}
		}
	}

	// Capacity, from latency. Runs per completed request, which is
	// fine: the slowness lives in Policy.Smoothing, which moves the
	// limit a fifth of the way at a time. Rate-limiting this call
	// instead would be a second timescale knob doing Smoothing's job,
	// and two knobs for one behaviour is how a controller becomes
	// untunable.
	hook := b.OnRelease
	b.mu.Unlock()
	if hook != nil {
		hook()
	}
}

// Stale reports whether (backendID, route) has no trustworthy latency
// data yet — same condition Score falls back from (missing, under 5
// samples, or the cell's last update is older than 30s). Used to
// decide whether a hedge should be skipped in favor of letting the
// real request through: a backend stuck at the top of the ranking
// while quietly degrading must still get a real sample occasionally,
// or every hedge keeps losing against it forever and its score never
// updates.
func (b *BackendInfo) Stale(backendID, route string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	route = b.key(route)

	perBackend, ok := b.routeLatency[backendID]
	if !ok {
		return true
	}
	stat, ok := perBackend[route]
	if !ok {
		return true
	}
	return stat.samples < 5 || time.Since(stat.lastUpdated) > 30*time.Second
}

// ExpectedLatency returns the same latency figure Score uses before
// applying the outstanding-count multiplier: the route's fresh EWMA,
// or backendID's cold-start average if that cell is stale. This is
// the "how long should this normally take" baseline a hedge threshold
// gets measured against.
func (b *BackendInfo) ExpectedLatency(backendID, route string) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	route = b.key(route)

	latency := b.backendAverage(backendID)
	if perBackend, ok := b.routeLatency[backendID]; ok {
		if stat, ok := perBackend[route]; ok {
			if stat.samples >= 5 && time.Since(stat.lastUpdated) <= 30*time.Second {
				latency = stat.ewma
			}
		}
	}
	// Scale before converting: time.Duration(float) truncates, so
	// time.Duration(11.7) * time.Millisecond would give 11ms.
	return time.Duration(latency * float64(time.Millisecond))
}

// Abandon marks a hedge race's loser finished: decrement outstanding,
// same as Fail, but deliberately kept separate from it. The caller
// must never route an abandoned attempt through healthcheck.Observe —
// losing a race isn't a backend failure, so it must not count toward
// probation the way a real error does.
func (b *BackendInfo) Abandon(backendID string) {
	b.mu.Lock()
	b.outstanding[backendID]--
	hook := b.OnRelease
	b.mu.Unlock()
	if hook != nil {
		hook()
	}
}

// Reset throws away everything learned about backendID's speed and
// capacity, so it is treated exactly like a backend seen for the
// first time: limit back to Policy.Min, every route cell gone. Wired
// to healthcheck's OnRecover — a backend back from dead is a cold
// start, and limitValue's doc explains why a cold start has to begin
// at the floor (the first window defines "no queueing").
//
// Route cells go too, not just the limit. Kept, the old noLoad would
// judge the new process against the dead one's baseline, and the old
// peak EWMA is the number that rated a black-holed backend the
// fastest in the pool. Losing them costs a few requests of Stale()
// (no hedging to it until 5 fresh samples), which is right for a
// backend that was just untrusted.
//
// Deliberately NOT reset:
//   - outstanding: requests may still be in flight to it. Their
//     release (Record/Fail/Abandon) decrements, so zeroing it here
//     would drive it negative and the backend would read emptier than
//     it is forever.
//   - attempts / lastAttempt: backendAverage compares attempts to
//     outstanding, so resetting one without the other breaks that.
//
// Does not call OnRelease: no slot was freed.
func (b *BackendInfo) Reset(backendID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.limits, backendID)
	delete(b.routeLatency, backendID)
}

// Remove forgets everything about backendID, but only if nothing is
// in flight to it, and reports whether it did. Discovery calls it for
// a backend DNS no longer lists, after the registry has stopped
// routing to it.
//
// Check and delete are one hold of b.mu, for the same reason Acquire
// is: checked separately, a request could take a slot in between and
// its release would then decrement a deleted counter, recreating it
// at -1, a backend that reads emptier than it is forever.
//
// A removed backend is gone for good: in Kubernetes a replacement pod
// gets a new IP, so it arrives as a new ID with no history, the same
// cold start as a backend seen for the first time.
func (b *BackendInfo) Remove(backendID string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.outstanding[backendID] != 0 {
		return false
	}
	delete(b.outstanding, backendID)
	delete(b.routeLatency, backendID)
	delete(b.attempts, backendID)
	delete(b.lastAttempt, backendID)
	delete(b.limits, backendID)
	return true
}

// Score returns the ranking number for backendID on this route —
// lower is better. Handler picks whichever healthy backend has the
// lowest Score for the incoming request's route.
func (b *BackendInfo) Score(backendID, route string) float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	route = b.key(route)

	latency := b.backendAverage(backendID) // cold default

	if perBackend, ok := b.routeLatency[backendID]; ok {
		if stat, ok := perBackend[route]; ok {
			if stat.samples >= 5 && time.Since(stat.lastUpdated) <= 30*time.Second {
				latency = stat.ewma
			}
		}
	}

	return latency * float64(b.outstanding[backendID]+1)
}

// limitFor is the in-flight ceiling in force for backendID right
// now: 0 means unlimited. The single place the three modes are
// resolved, so Full and Acquire cannot disagree about what the limit
// is.
//
// Caller must hold b.mu.
func (b *BackendInfo) limitFor(backendID string) int {
	switch b.Mode {
	case LimitFixed:
		return b.MaxConn
	case LimitAdaptive:
		// Never rounds down to 0: that would read as "unlimited" and
		// turn the controller's floor into its opposite.
		return max(1, int(b.limitValue(backendID)))
	default:
		return 0
	}
}

// limitValue is the adaptive limit as the controller sees it, in
// floating point, seeding a backend's first value from MaxConn.
//
// Float because the controller moves the limit fractionally. Storing
// it as an int would round every update smaller than 1 straight back
// to where it started, so any Smoothing below about 1/limit would
// leave the limit permanently frozen — a controller that looks
// correct, logs sensible gradients, and never moves.
//
// The adaptive limit always starts at Policy.Min and grows. MaxConn
// is deliberately NOT used as the seed, even though it is the natural
// thing to reach for, and the reason is a measured failure:
//
// The first window to close sets noLoad unconditionally — there is
// nothing to compare against yet — so whatever latency is seen first
// becomes the definition of "no queueing". Seed above the backend's
// real capacity and that first measurement is taken while it is
// already queueing. The queueing is recorded as healthy, the gradient
// then reads ~1.0, and the limit never corrects. Measured 28 Nov 2026
// on a pool whose true capacity was ~16: seeded at 48 it settled at
// 25/23, and at every Probe value tried (0.5, 1.0, 2.0) it stalled
// high with the two backends disagreeing. Seeded at 4 the same pool
// converged to 17/17, 18/18 and 20/20 — tight, repeatable, identical
// across backends.
//
// Starting low makes that unreachable, because the first window is
// then taken at low concurrency, which is exactly when "no queueing"
// is actually true. Netflix's limiter starts small and grows for the
// same reason.
//
// The cost is honest and bounded: for the first few seconds after
// start the proxy is more restrictive than it needs to be, so a proxy
// restarted under full load sheds more during the ramp. Measured ramp
// from 4 to 17 is under 13s, and growth compounds because the probe
// term scales with sqrt(limit). A bounded, self-correcting ramp beats
// a permanent, silent over-admission.
//
// Caller must hold b.mu.
func (b *BackendInfo) limitValue(backendID string) float64 {
	lim, ok := b.limits[backendID]
	if ok {
		return lim
	}
	lim = b.Policy.Min
	if lim < 1 {
		lim = 1
	}
	b.limits[backendID] = lim
	return lim
}

// gradient is Gradient without the locking, for callers already
// holding b.mu. Split from the exported version on purpose: an
// exported method that quietly requires its caller to hold a
// non-reentrant mutex is a deadlock with a doc comment in front of it.
func (b *BackendInfo) gradient(backendID string) (float64, bool) {
	perBackend, ok := b.routeLatency[backendID]
	if !ok {
		return 1, false
	}

	worst, found := math.Inf(1), false
	for _, stat := range perBackend {
		// Same freshness bar Score and Stale use, plus the two numbers
		// this calculation needs to exist at all.
		if stat.samples < 5 || stat.noLoad <= 0 || stat.rtt <= 0 {
			continue
		}
		if time.Since(stat.lastUpdated) > 30*time.Second {
			continue
		}
		if g := stat.noLoad / stat.rtt; g < worst {
			worst, found = g, true
		}
	}
	if !found {
		return 1, false
	}
	return worst, true
}

// Gradient is the controller's input for backendID: how much of its
// current response time is queueing rather than work, as
// bestTime/currentTime. 1.0 means no queueing detected. Reports false
// when there is not enough data to say.
//
// Computed per route and then combined, taking the *worst* (lowest)
// gradient across the backend's routes, because concurrency is a
// property of the backend and latency is a property of the route.
//
// Why not one latency number per backend, which would be simpler: a
// backend-wide average moves when the traffic *mix* moves, not only
// when load moves. On a /cheap=5ms, /expensive=50ms pool at an 80/20
// mix, the average request is ~14ms. Shift the mix to 20/80 and it is
// ~41ms — same backend, same workers, nothing wrong with it — and the
// gradient reads 14/41 = 0.34, "catastrophic congestion", collapsing
// the limit on a healthy backend because clients asked for different
// work. Per route, /cheap is compared against /cheap's own best and
// /expensive against its own, and both read ~1.0.
//
// The simpler version is still reachable for the benchmark: -per-route
// false collapses every route onto one cell, so a mid-run mix shift
// shows the failure directly.
func (b *BackendInfo) Gradient(backendID string) (float64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.gradient(backendID)
}

// Limit reports the ceiling currently in force for backendID.
// Instrumentation and benchmark output — the adaptive limit's whole
// story is a line on a graph, so it has to be readable from outside.
func (b *BackendInfo) Limit(backendID string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.limitFor(backendID)
}

// InFlight reports how many requests backendID has outstanding right
// now. Instrumentation only, read by the Prometheus collector at
// scrape time. Like Full, it is stale the moment the lock is
// released, so no decision may read it.
func (b *BackendInfo) InFlight(backendID string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.outstanding[backendID]
}

// Snapshot is one line of per-backend state for the metrics log:
// in-flight count, limit, and gradient.
//
// The in-flight counts are the cheapest possible check that no
// release site was missed: once load stops, every one of them must be
// back at 0. A leaked slot never announces itself — the backend just
// reads one fuller, then two, until it reads permanently full and
// quietly stops receiving traffic.
func (b *BackendInfo) Snapshot() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	ids := make([]string, 0, len(b.outstanding))
	for id := range b.outstanding {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	var sb strings.Builder
	for i, id := range ids {
		if i > 0 {
			sb.WriteString("  ")
		}
		g, ok := b.gradient(id)
		gText := "n/a"
		if ok {
			gText = fmt.Sprintf("%.2f", g)
		}
		fmt.Fprintf(&sb, "%s: inflight=%d limit=%d gradient=%s",
			id, b.outstanding[id], b.limitFor(id), gText)
	}
	return sb.String()
}

// Debug reports each route cell's controller inputs for backendID.
// Benchmark instrumentation: when the limit settles somewhere
// surprising, the question is always which route's gradient dragged
// it there, and that is not answerable from the combined number.
func (b *BackendInfo) Debug(backendID string) string {
	b.mu.Lock()
	defer b.mu.Unlock()

	perBackend := b.routeLatency[backendID]
	routes := make([]string, 0, len(perBackend))
	for r := range perBackend {
		routes = append(routes, r)
	}
	sort.Strings(routes)

	var sb strings.Builder
	for _, r := range routes {
		st := perBackend[r]
		name := r
		if name == "" {
			name = "(all)"
		}
		g := 0.0
		if st.noLoad > 0 && st.rtt > 0 {
			g = st.noLoad / st.rtt
		}
		fmt.Fprintf(&sb, " [%s n=%d rtt=%.1f noLoad=%.1f g=%.2f peak=%.1f win(n=%d max=%.1f span=%v)]",
			name, st.samples, st.rtt, st.noLoad, g, st.ewma,
			st.lastN, st.lastMax, st.lastSpan.Round(time.Millisecond))
	}
	return sb.String()
}

// Full reports whether backendID is at its in-flight ceiling, so
// Decide can rank a full backend out rather than hand back one the
// request would only have to queue behind.
//
// Advisory only: it answers for the instant b.mu was held, and the
// slot may be gone by the time the caller acts. Acquire is the
// authoritative, atomic answer. Full exists so the common case does
// not have to find out the hard way.
func (b *BackendInfo) Full(backendID string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	lim := b.limitFor(backendID)
	return lim > 0 && b.outstanding[backendID] >= lim
}

// Acquire reserves one in-flight slot on backendID and reports
// whether it got one. It supersedes Start: identical bookkeeping,
// plus the ceiling.
//
// Why Start could not simply be called after a limit check: that is
// read, decide, increment — two separate holds of b.mu with a gap in
// the middle. Under concurrency every arriving request reads the same
// single free slot, every one of them decides it may proceed, and all
// of them increment. The limit would be exceeded by exactly the
// number of requests that happened to arrive together, which is
// largest precisely when the pool is busiest. Check and increment
// have to be one critical section; that is this method.
func (b *BackendInfo) Acquire(backendID string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	if lim := b.limitFor(backendID); lim > 0 && b.outstanding[backendID] >= lim {
		return false
	}

	b.outstanding[backendID]++
	b.attempts[backendID]++
	b.lastAttempt[backendID] = time.Now()
	return true
}

// backendAverage is backendID's mean ewma across all its routes.
// Two different "no data" cases, deliberately not treated the same:
//   - never attempted at all -> 0 (new backend, give it a chance)
//   - attempted, but never once succeeded -> +Inf (it has had its
//     chance and failed every time — must not look like the fastest
//     backend in the fleet just because Fail() never recorded a
//     latency for it)
//
// Caller must hold b.mu; this does not lock (Mutex isn't reentrant).
func (b *BackendInfo) backendAverage(backendID string) float64 {
	perBackend, ok := b.routeLatency[backendID]
	if ok && len(perBackend) > 0 {
		var sum float64
		for _, stat := range perBackend {
			sum += stat.ewma
		}
		return sum / float64(len(perBackend))
	}
	if b.attempts[backendID] == 0 {
		return 0 // never attempted: new backend, give it a chance
	}
	// Attempted, but nothing has come back yet — every attempt so far
	// is still in flight. That is missing information, not a verdict,
	// so treat it like a new backend.
	//
	// Without this, a cold start under concurrency breaks: 20 clients
	// arrive at once, every backend has attempts > 0 and no completed
	// sample, so every Score is +Inf and Decide has nothing to pick.
	// A single warm-up request hides it, which is exactly why it took
	// a benchmark without one to show up.
	if b.attempts[backendID]-b.outstanding[backendID] == 0 {
		return 0
	}
	// Completed attempts exist and not one produced a latency sample:
	// this backend fails everything it is given.
	//
	// But +Inf cannot be permanent, or it starves. The only thing that
	// creates a latency sample is Record, Record only runs on a real
	// request, and a request only arrives if the score is not +Inf —
	// so one failed first attempt would sideline a backend forever,
	// with nothing to decay and no path back. That hits a backend
	// that was merely slow to boot, and it hits a brand-new backend
	// whose first request happened to lose a hedge race (a race loser
	// is Abandon()ed, which records no sample either).
	//
	// Nor can healthcheck rescue it: probation needs three
	// *consecutive* errors, and even after an active probe brings a
	// backend back, Healthy() saying yes does not help while Decide
	// ranks by Score and +Inf loses to any finite number.
	//
	// So the penalty expires. After coldProbeInterval with no attempt
	// at all, it reads as "no information" again and one request gets
	// through. That request either succeeds, producing a real sample,
	// or fails, and the penalty applies for another interval.
	// Self-limiting, because Start() stamps lastAttempt.
	if time.Since(b.lastAttempt[backendID]) > coldProbeInterval {
		return 0
	}
	return math.Inf(1)
}
