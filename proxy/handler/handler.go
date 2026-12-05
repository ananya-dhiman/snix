// Package handler is the Proxy Handler: given a request and the
// current backend state, produces the routing decision.
package handler

import (
	"errors"
	"math"
	"net/http"
	"sort"

	"snix/proxy/backendinfo"
	"snix/proxy/healthcheck"
	"snix/proxy/registry"
)

// Decide's refusals, as sentinels rather than fresh errors, because
// the caller has to tell them apart and act differently.
//
// ErrAllFull is the one that matters: the pool is healthy and simply
// busy, so waiting is likely to work and admit should queue the
// request. The other two say the pool is not in a state any amount
// of waiting improves, so the only honest answer is an immediate
// 503. Collapsing them into one error would mean either queueing
// behind an unhealthy pool or shedding a burst that was about to
// clear — the two mistakes admission control exists to avoid.
var (
	ErrNoHealthy = errors.New("no healthy backends")
	ErrAllInf    = errors.New("every healthy backend scores +Inf")
	ErrAllFull   = errors.New("every healthy backend is at MaxConn")
)

type Handler struct {
	reg  *registry.Registry
	info *backendinfo.BackendInfo
	hc   *healthcheck.Check
}

func New(reg *registry.Registry, info *backendinfo.BackendInfo, hc *healthcheck.Check) *Handler {
	return &Handler{reg: reg, info: info, hc: hc}
}

// Backends lists every registered backend ID. Instrumentation only.
func (h *Handler) Backends() []string {
	all := h.reg.All()
	out := make([]string, 0, len(all))
	for _, b := range all {
		out = append(out, b.ID)
	}
	sort.Strings(out)
	return out
}

// Decide returns the healthy backend with the lowest Score for this
// request's route. "Healthy" is decided by hc, not registry.Backend's
// own flag directly — hc.Healthy accounts for a dead backend whose
// cooldown has elapsed, which Decide must let through as the
// half-open test.
func (h *Handler) Decide(req *http.Request) (registry.Backend, error) {
	return h.decide(req, "")
}

// DecideExcluding is Decide with one backend taken out of
// consideration: the failover choice after an attempt on excludeID
// has already failed.
//
// Deliberately *not* DecideFallback, which is the hedge's chooser.
// DecideFallback refuses outright when half the pool or more is
// unhealthy, and it only considers Stable backends. Both of those are
// right for a hedge and backwards for a retry:
//
//   - The degradation gate exists because a hedge doubles load on a
//     pool with no spare capacity. A retry adds nothing — the request
//     was always going to be served once, and the first server
//     failed. Worse, "half the pool is dead" is the exact condition
//     under which failover is most valuable, so the gate disables
//     retry precisely when it is needed. Measured: with two backends
//     and one killed, 22 of 23 retries were refused by this gate
//     alone.
//
//   - Stable excludes a probation or half-open backend. A hedge must
//     not touch those because a hedge that loses its race is only
//     Abandon()ed, so it steals the half-open probe without ever
//     reporting a verdict. A retry always goes through record(),
//     which calls Observe, so it reports an outcome either way — it
//     can serve as the probe instead of stealing it.
//
// So failover is just Decide again, minus the backend that failed.
func (h *Handler) DecideExcluding(req *http.Request, excludeID string) (registry.Backend, error) {
	return h.decide(req, excludeID)
}

func (h *Handler) decide(req *http.Request, excludeID string) (registry.Backend, error) {
	backends := h.reg.All()

	out := make([]registry.Backend, 0, len(backends))
	for _, x := range backends {
		if x.ID == excludeID {
			continue
		}
		if h.hc.Healthy(x.ID) {
			out = append(out, x)
		}
	}
	if len(out) == 0 {
		return registry.Backend{}, ErrNoHealthy
	}

	// Full backends are filtered out rather than scored down.
	// Making a full backend merely expensive (say, +Inf) would blur it
	// into the "tried and never succeeded" case that already owns
	// +Inf, and the caller could no longer tell "busy, wait a moment"
	// from "broken, give up" — the distinction the three sentinels
	// above exist to carry, and the one admit needs to decide between
	// queueing and shedding.
	open := make([]registry.Backend, 0, len(out))
	for _, x := range out {
		if !h.info.Full(x.ID) {
			open = append(open, x)
		}
	}
	if len(open) == 0 {
		return registry.Backend{}, ErrAllFull
	}

	lowest := math.Inf(1)
	var best registry.Backend
	for _, a := range open {
		currScore := h.info.Score(a.ID, req.URL.Path)
		if currScore < lowest {
			lowest = currScore
			best = a
		}
	}
	if math.IsInf(lowest, 1) {
		return registry.Backend{}, ErrAllInf
	} // in case no backend is usable

	return best, nil
}

// DecideFallback returns the best healthy backend for this request's
// route, excluding excludeID (the backend already chosen as primary)
// — the second attempt a hedge races against.
//
// Same ranking as Decide, but judged by hc.Stable rather than
// hc.Healthy, and with one extra gate: if half the pool or more is
// dead or in probation, it refuses to pick anything. A hedge
// into a failing pool adds load to backends that are already losing,
// and the spare capacity that makes hedging pay off isn't there.
//
// Decide can never refuse — the request has to go somewhere.
// DecideFallback can, because declining only means "no hedge this
// time," not a failed request. That asymmetry is why the gate lives
// here and not in Decide.
//
// A full backend is skipped here too. A hedge must never wait for a
// slot (admit.TryAcquire is non-blocking on purpose), so handing one
// a saturated backend only burns the hedge for nothing. Note it is
// skipped *after* being counted toward pool health: a backend at its
// limit is busy, not sick, and must not make the pool look degraded.
//
// Still not covered here: a fully healthy pool that is uniformly
// slow. Every gate below passes, so the threshold fires on every
// request and traffic doubles. Only a global hedge budget (cap
// hedges at a few percent of requests) stops that one.
func (h *Handler) DecideFallback(req *http.Request, excludeID string) (registry.Backend, error) {
	all := h.reg.All()

	lowest := math.Inf(1)
	var best registry.Backend
	healthy := 0

	for _, b := range all {
		// Stable, not Healthy: a probation or half-open backend is
		// eligible for a real request but must not be hedged onto,
		// and must not count toward the pool being in good shape.
		if !h.hc.Stable(b.ID) {
			continue
		}
		healthy++ // counted before the skip: the primary is stable, just not a candidate
		if b.ID == excludeID {
			continue
		}
		if h.info.Full(b.ID) {
			continue
		}
		if score := h.info.Score(b.ID, req.URL.Path); score < lowest {
			lowest, best = score, b
		}
	}

	// Half or fewer healthy, without floats.
	if healthy*2 <= len(all) {
		return registry.Backend{}, errors.New("pool too degraded to hedge")
	}

	// Loop never assigned, so lowest is untouched: either nothing was
	// eligible, or every candidate scored +Inf (tried, never once
	// succeeded).
	if math.IsInf(lowest, 1) {
		return registry.Backend{}, errors.New("no eligible hedge backend")
	}

	return best, nil
}
