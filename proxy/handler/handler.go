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

	return best, nil
}
