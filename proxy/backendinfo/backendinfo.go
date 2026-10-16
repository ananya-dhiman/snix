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
}

func New() *BackendInfo {
	return &BackendInfo{
		outstanding:  make(map[string]int),
		routeLatency: make(map[string]map[string]*routeStat),
		attempts:     make(map[string]int),
	}
}

// Start marks one request as in flight for backendID. Call before
// RoundTrip.
func (b *BackendInfo) Start(backendID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.outstanding[backendID]++
	b.attempts[backendID]++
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

	ms := float64(latency.Milliseconds())
	if ms > stat.ewma {
		stat.ewma = ms 
	} else {
		stat.ewma = stat.ewma*0.9 + ms*0.1 // decay slowly
	}
	stat.samples++
	stat.lastUpdated = time.Now()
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
		return 0
	}
	return math.Inf(1)
}
