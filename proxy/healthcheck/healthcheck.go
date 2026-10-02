// Package healthcheck is the Inferred Backend Check component:
// latency-induced probation. A backend that keeps responding slowly or
// failing gets pulled from rotation, then retried later with small
// test traffic (half-open), per "The Tail at Scale" and the Netflix
// Ribbon WeightedResponseTimeRule failure mode (fast health check,
// slow real work).
package healthcheck

import (
	"time"

	"snix/proxy/registry"
)

// Check tracks per-backend health and drives the probation state
// machine: healthy -> probation -> half-open -> healthy or dead.
type Check struct {
	// TODO: reference to *registry.Registry (to call SetHealthy)
	// TODO: per-backend failure/slow-response counters
	// TODO: probation state per backend
}

func New(reg *registry.Registry) *Check {
	// TODO
	panic("TODO")
}

// Observe feeds a completed request's outcome in and updates the
// backend's probation state, writing the result to the Registry.
func (c *Check) Observe(backendID string, latency time.Duration, err error) {
	// TODO
}

// Healthy reports whether a backend should currently receive traffic.
func (c *Check) Healthy(backendID string) bool {
	// TODO
	panic("TODO")
}
