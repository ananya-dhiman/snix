// Package handler is the Proxy Handler: given a request and the
// current backend state, produces the routing decision.
package handler

import (
	"errors"
	"math"
	"net/http"

	"snix/proxy/backendinfo"
	"snix/proxy/healthcheck"
	"snix/proxy/registry"
)

type Handler struct {
	reg  *registry.Registry
	info *backendinfo.BackendInfo
	hc   *healthcheck.Check
}

func New(reg *registry.Registry, info *backendinfo.BackendInfo, hc *healthcheck.Check) *Handler {
	return &Handler{reg: reg, info: info, hc: hc}
}

// Decide returns the healthy backend with the lowest Score for this
// request's route. "Healthy" is decided by hc, not registry.Backend's
// own flag directly — hc.Healthy accounts for a dead backend whose
// cooldown has elapsed, which Decide must let through as the
// half-open test.
func (h *Handler) Decide(req *http.Request) (registry.Backend, error) {
	backends := h.reg.All()

	out := make([]registry.Backend, 0, len(backends))
	for _, x := range backends {
		if h.hc.Healthy(x.ID) {
			out = append(out, x)
		}
	}
	if len(out) == 0 {
		return registry.Backend{}, errors.New("no healthy backends")
	}

	lowest := math.Inf(1)
	var best registry.Backend
	for _, a := range out {
		currScore := h.info.Score(a.ID, req.URL.Path)
		if currScore < lowest {
			lowest = currScore
			best = a
		}
	}
	if math.IsInf(lowest, 1) {
		return registry.Backend{}, errors.New("every healthy backend scores +Inf")
	} //Incase no backend is healthy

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
