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
//
// Design questions to answer before writing the body (your call, not
// prescribed):
//   - What state does one backend need? At minimum: which of the
//     named states it's in, and whatever counters/timestamps decide
//     when it moves between them.
//   - What trips healthy -> probation? The package doc below already
//     commits to "latency-induced probation" (slow OR failing), per
//     the design page's "circuit breaker + half-open retry" decision
//     and the signals table in notes/Network/proxy.md — consecutive
//     failures and success-rate-vs-peers are both on that table, each
//     with a named false-positive risk you already wrote down there.
//     Re-read that table before picking one.
//   - What does probation -> half-open look like, and what decides
//     half-open -> healthy vs half-open -> probation again? ("small
//     test traffic" per the doc comment — how much is small?)
//   - Does a backend in probation get removed from rotation entirely,
//     or just scored worse? (Removing entirely is what SetHealthy
//     does today — Decide() already filters on it.)
//   - Observe is called on every request, success or failure, so its
//     body is the state machine's only entry point. Keep it cheap —
//     it's in the hot path, same constraint as Score.
type Check struct {
	reg *registry.Registry
	// TODO: your per-backend state (map[string]*yourStateType, + a
	// mutex, following backendinfo's pattern of copy-free internal
	// maps guarded by one lock).
}

func New(reg *registry.Registry) *Check {
	// TODO: initialize your per-backend state map(s).
	panic("TODO")
}

// Observe feeds a completed request's outcome in and updates the
// backend's probation state, writing the result to the Registry via
// c.reg.SetHealthy — Decide() reads that flag already, so Handler
// needs no changes once this writes to it correctly.
func (c *Check) Observe(backendID string, latency time.Duration, err error) {
	// TODO
}

// Healthy reports whether a backend should currently receive traffic.
// (Decide() currently reads registry.Backend.Healthy directly, set via
// SetHealthy from Observe — this method is here for anything that
// wants to ask Check directly instead of going through Registry.)
func (c *Check) Healthy(backendID string) bool {
	// TODO
	panic("TODO")
}
