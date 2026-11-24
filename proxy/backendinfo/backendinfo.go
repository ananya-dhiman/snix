// Package backendinfo tracks what Snix has observed about each
// backend from real traffic: how many requests are in flight, and how
// slow each route has recently been on each backend (the latency
// cache). Score combines both into the number Handler ranks healthy
// backends by.
package backendinfo

import (
	"math"
	"sync"
	"time"
)

// coldProbeInterval is how long a backend with no successful sample
// stays scored at +Inf before one request is let through to re-test
// it. Matches healthcheck's dead-backend cooldown — same idea, one
// layer down.
const coldProbeInterval = 10 * time.Second

type routeStat struct {
	ewma        float64 // ms, peak EWMA
	samples     int
	lastUpdated time.Time // set in Record; Score treats an old cell as cold too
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
}

func New() *BackendInfo {
	return &BackendInfo{
		outstanding:  make(map[string]int),
		routeLatency: make(map[string]map[string]*routeStat),
		attempts:     make(map[string]int),
		lastAttempt:  make(map[string]time.Time),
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

// Start marks one request as in flight for backendID. Call before
// RoundTrip.
func (b *BackendInfo) Start(backendID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.outstanding[backendID]++
	b.attempts[backendID]++
	b.lastAttempt[backendID] = time.Now()
}

// Fail marks the request finished without touching the latency
// estimate. Call after RoundTrip returns an error (connect/timeout/
// reset), instead of Record — a fast failure (e.g. connection
// refused) must not look like a fast, healthy response to Score.
func (b *BackendInfo) Fail(backendID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.outstanding[backendID]--
}

// Record marks the request finished and updates the (backend, route)
// latency cell. Call after RoundTrip returns.
//
// TODO — your logic, the peak EWMA update:
//  1. Decrement outstanding[backendID].
//  2. Get-or-create the routeStat for (backendID, route).
//  3. If this sample is slower than the current estimate, jump the
//     estimate straight to the sample (the "peak").
//  4. Otherwise, decay the estimate a little toward the sample —
//     e.g. estimate = estimate*0.9 + sample*0.1.
//  5. Increment samples, set lastUpdated = time.Now().
func (b *BackendInfo) Record(backendID, route string, latency time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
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
	if ms > stat.ewma {
		stat.ewma = ms
	} else {
		stat.ewma = stat.ewma*0.9 + ms*0.1 // decay slowly
	}
	stat.samples++
	stat.lastUpdated = time.Now()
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
	defer b.mu.Unlock()
	b.outstanding[backendID]--
}

// Score returns the ranking number for backendID on this route —
// lower is better. Handler picks whichever healthy backend has the
// lowest Score for the incoming request's route.
//
// TODO — your logic:
//  1. Look up the routeStat for (backendID, route).
//  2. Missing, samples < 5, or time.Since(lastUpdated) > 30s: fall
//     back to backendID's overall average across all its routes
//     instead (cold cell) — stale and missing get the same treatment.
//  3. Multiply that latency by (outstanding[backendID] + 1).
//  4. Return the result.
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
	// *consecutive* errors, and even at half-open, Healthy() saying
	// yes does not help while Decide ranks by Score and +Inf loses to
	// any finite number.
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
