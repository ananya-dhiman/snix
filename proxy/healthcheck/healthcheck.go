// Package healthcheck is the Inferred Backend Check component: error-
// triggered probation. A backend that keeps failing outright (not
// just responding slowly — Score already demotes slow backends
// continuously, and a slow-enough backend eventually times out into
// an error anyway) gets pulled from rotation, then retried later with
// one test request (half-open), per "The Tail at Scale" and the
// Netflix Ribbon WeightedResponseTimeRule failure mode.
package healthcheck

import (
	"log"
	"sync"
	"time"

	"snix/proxy/registry"
)

// Check tracks per-backend health and drives the probation state
// machine: healthy -> probation -> half-open -> healthy or dead.
//
// Design, decided:
//   - healthy -> probation: 3 consecutive connection errors (err !=
//     nil on Observe). Pure error count, no latency comparison — a
//     backend that's merely slow doesn't need this path, Score
//     already handles it, and anything slow enough to matter times
//     out into an error on its own (Listener's requestTimeout).
//   - probation: the next 20 requests to this backend are the trial.
//     >= 80% succeed -> healthy (reset counters). Otherwise -> dead.
//   - dead -> half_open: after a cooldown has elapsed. Healthy()
//     returning true once the cooldown's up (even though state is
//     still "dead") is what lets Decide() route one real request to
//     it again — that request IS the half-open test, no separate
//     ticker needed.
//   - half_open: that one test request's outcome decides everything.
//     Success -> healthy. Failure -> dead, cooldown restarts.
//
// All decided and implemented below. Two things worth remembering,
// not obvious from the code alone:
//   - Probation does not protect, only measures. Fail() never touches
//     the latency estimate, so Score does not get worse just because
//     a backend is erroring during probation — it keeps its traffic
//     share through the whole 20-request trial. Protection (full
//     exclusion) only starts at dead.
//   - Healthy() returning true for a dead-but-cooldown-expired backend
//     is not a guaranteed single probe. Decide() calls Healthy() on
//     every candidate while building its list, and Healthy() has no
//     side effect — under concurrent load, more than one in-flight
//     request can see "eligible" before the first one's Observe call
//     flips the state back. Accepted gap for this scope: "probably
//     about one test request," not "exactly one."
type healthState int

const (
	stateHealthy healthState = iota
	stateProbation
	stateDead
)

// cooldown is how long a dead backend sits out before the next real
// request to it is allowed through as the half-open test.
const cooldown = 10 * time.Second

// backendState is one backend's probation bookkeeping.
type backendState struct {
	state healthState

	continuousErrors int

	probationSeen int
	probationGood int

	lastTransition time.Time
}

type Check struct {
	mu       sync.Mutex
	reg      *registry.Registry
	backends map[string]*backendState

	// OnRecover is called once each time a backend goes dead ->
	// healthy, so whoever owns that backend's learned state can throw
	// it away. Nil means nobody is listening.
	//
	// A recovered backend is a cold start: whatever it learned before
	// it died describes a process that no longer exists, and it may
	// have come back with less capacity than it left with. Measured 28
	// Nov 2026: without a reset, b5 came back on the limit frozen at
	// its death, and a controller walking a stale-high limit down is
	// the direction it converges in worst.
	//
	// Called with c.mu NOT held — same rule as backendinfo.OnRelease.
	// The hook takes backendinfo's lock, and nothing else in the proxy
	// takes c.mu then b.mu; calling it under c.mu would invent a lock
	// order the rest of the code does not follow.
	//
	// Set once at startup, before any request is served, and never
	// written again — which is why reading it outside c.mu is safe.
	OnRecover func(backendID string)
}

func New(reg *registry.Registry) *Check {
	return &Check{
		reg:      reg,
		backends: make(map[string]*backendState),
	}
}

// Observe feeds a completed request's outcome in and updates the
// backend's probation state. It also writes dead/alive through to the
// Registry via c.reg.SetHealthy, kept in sync for visibility — but
// Decide() asks c.Healthy directly, not the Registry flag, since only
// Healthy() knows about the cooldown override.
//
// latency is unused by the probation trigger itself (see package doc)
// but is part of the fixed signature — Listener passes it regardless.
func (c *Check) Observe(backendID string, latency time.Duration, err error) {
	// Split in two so the state machine can keep its defer'd unlock
	// while OnRecover still runs after the lock is released.
	if c.observe(backendID, err) && c.OnRecover != nil {
		c.OnRecover(backendID)
	}
}

// observe is Observe's state machine, run under c.mu. Reports whether
// this call moved the backend dead -> healthy.
func (c *Check) observe(backendID string, err error) (recovered bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	s, ok := c.backends[backendID]
	if !ok {
		s = &backendState{}
		c.backends[backendID] = s
	}

	switch s.state {
	case stateHealthy:
		if err != nil {
			s.continuousErrors++
			if s.continuousErrors == 3 {
				s.state = stateProbation
				log.Printf("health: %s healthy -> probation (3 errors in a row, last: %v)", backendID, err)
				s.probationSeen = 0
				s.probationGood = 0
				s.lastTransition = time.Now()
			}
		} else {
			s.continuousErrors = 0
		}

	case stateProbation:
		if err == nil {
			s.probationGood++
		}
		s.probationSeen++

		if s.probationSeen >= 20 {
			successRate := float64(s.probationGood) / float64(s.probationSeen) * 100
			if successRate < 80 {
				s.state = stateDead
				c.reg.SetHealthy(backendID, false)
				log.Printf("health: %s probation -> dead (%.0f%% of %d succeeded)", backendID, successRate, s.probationSeen)
			} else {
				s.state = stateHealthy
				s.continuousErrors = 0
				log.Printf("health: %s probation -> healthy (%.0f%% of %d succeeded)", backendID, successRate, s.probationSeen)
			}
			s.probationSeen = 0
			s.probationGood = 0
			s.lastTransition = time.Now()
		}

	case stateDead:
		// Decide() only routes here at all once Healthy() has already
		// decided the cooldown elapsed — so this call IS the
		// half-open test, even though s.state still reads "dead".
		// One request, one verdict, no counters.
		if err == nil {
			s.state = stateHealthy
			s.continuousErrors = 0
			c.reg.SetHealthy(backendID, true)
			recovered = true
			log.Printf("health: %s dead -> healthy (half-open probe succeeded)", backendID)
		}
		// err != nil: stays dead, cooldown restarts either way.
		s.lastTransition = time.Now()
	}
	return recovered
}

// Stable reports whether a backend is in good shape right now — not
// in probation, not dead, not a half-open probe.
//
// This is a stricter question than Healthy(), and the difference
// matters. Healthy() means "eligible for traffic": it is true during
// probation (the trial needs traffic to measure a success rate) and
// true for a dead backend whose cooldown has elapsed (that one
// request IS the half-open test). Both are answers to "the request
// has to go somewhere, may it go here."
//
// Optional work needs the other question. A hedge is not obliged to
// go anywhere, and it is not the half-open probe — that probe
// belongs to Decide, where a real request is being placed. Sending a
// hedge to a backend under suspicion wastes the hedge and, worse,
// steals the probe without ever reporting a verdict, since a race
// loser is only Abandon()ed and never Observe()d.
func (c *Check) Stable(backendID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	s, ok := c.backends[backendID]
	if !ok {
		return true // never observed yet, no reason to suspect it
	}
	return s.state == stateHealthy
}

// States lists every value State can return, so a metrics collector
// can emit one series per state, 0 for the ones a backend is not in.
// Without the zeros, a graph cannot show a backend *leaving* a state.
var States = []string{"healthy", "probation", "dead", "half_open"}

// State names a backend's current probation state, for metrics.
//
// "half_open" is not a separate state in the machine: it is a dead
// backend whose cooldown has elapsed, so Healthy() lets the next
// request through as the probe. It is reported separately because
// on a dashboard, "dead and refusing" and "dead but about to be
// tested" are different situations.
func (c *Check) State(backendID string) string {
	c.mu.Lock()
	defer c.mu.Unlock()

	s, ok := c.backends[backendID]
	if !ok {
		return "healthy"
	}
	switch s.state {
	case stateProbation:
		return "probation"
	case stateDead:
		if time.Since(s.lastTransition) > cooldown {
			return "half_open"
		}
		return "dead"
	default:
		return "healthy"
	}
}

// Healthy reports whether a backend should currently receive traffic.
// Decide() calls this directly (not registry.Backend.Healthy) because
// this is the only place that knows a dead backend's cooldown has
// elapsed and it should be let through once as the half-open test.
func (c *Check) Healthy(backendID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	s, ok := c.backends[backendID]
	if !ok {
		return true // never observed yet, no reason to exclude it
	}
	if s.state != stateDead {
		return true
	}
	return time.Since(s.lastTransition) > cooldown
}
