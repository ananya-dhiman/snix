// Package healthcheck is the Inferred Backend Check component: error-
// triggered probation. A backend that keeps failing outright (not
// just responding slowly — Score already demotes slow backends
// continuously, and a slow-enough backend eventually times out into
// an error anyway) gets pulled from rotation, then re-tested later by
// an active probe that snix sends itself, per "The Tail at Scale" and
// the Netflix Ribbon WeightedResponseTimeRule failure mode.
//
// Passive in, active out. Going *into* probation and dead is decided
// by real traffic, because real traffic is the only honest witness of
// whether a backend serves. Coming back *out* of dead is decided by a
// synthetic probe, because the alternative (using a real client's
// request as the half-open test) was measured to cost that client.
// Changed 16 Dec 2026: with b5 frozen by `docker pause`, every
// half-open test was a real request that could not be hedged (the
// backend's latency data had been reset at death, so Stale() blocked
// it), waited out the full 5s request timeout, and came back as a 502:
// ~9 clients a minute, 38 x 502 over a 5-minute freeze. A probe costs
// no client anything; that is why Envoy and HAProxy do it this way.
package healthcheck

import (
	"context"
	"io"
	"log"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"snix/proxy/registry"
)

// Check tracks per-backend health and drives the probation state
// machine: healthy -> probation -> healthy or dead; dead -> (probe)
// -> healthy or dead again.
//
// Design, decided:
//   - healthy -> probation: 3 consecutive connection errors (err !=
//     nil on Observe). Pure error count, no latency comparison — a
//     backend that's merely slow doesn't need this path, Score
//     already handles it, and anything slow enough to matter times
//     out into an error on its own (Listener's requestTimeout).
//   - probation: the next 20 requests to this backend are the trial.
//     >= 80% succeed -> healthy (reset counters). Otherwise -> dead.
//   - dead: out of rotation completely. Healthy() is false, so no
//     real request is sent there, not even after the cooldown.
//   - dead -> probe: once the cooldown has elapsed, Start's loop sends
//     one synthetic request. Success -> healthy. Failure -> stays
//     dead, cooldown restarts. While it is in flight State() reports
//     "half_open".
//   - Results of real requests that arrive while a backend is dead
//     are ignored. Nothing new is routed to a dead backend, so such a
//     result can only come from a request sent *before* the death,
//     and it says nothing about whether the backend has recovered.
//     Before 16 Dec 2026 a late success like that was taken for the
//     half-open probe and resurrected the backend in the same second,
//     skipping the cooldown (seen twice on a CPU-throttled b5).
//
// All decided and implemented below. Two things worth remembering,
// not obvious from the code alone:
//   - Probation does not protect, only measures. Fail() never touches
//     the latency estimate, so Score does not get worse just because
//     a backend is erroring during probation — it keeps its traffic
//     share through the whole 20-request trial. Protection (full
//     exclusion) only starts at dead.
//   - Exactly one probe per backend at a time: backendState.probing
//     is set under c.mu before the probe starts. (The old real-request
//     half-open test was "about one", since several concurrent
//     requests could see the backend eligible at once.)
//   - If every backend is dead, clients get a fast 503 until a probe
//     brings one back. Under the old design the next client request
//     would have been the test; recovery time is about the same
//     (cooldown + one probe), but no client pays for it now.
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

	// probing is true while an active probe to this backend is in
	// flight, so the probe loop never sends two at once.
	probing bool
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

	// ProbePath is the path the active probe GETs on a dead backend.
	// Set before Start. "/" by default: any HTTP server answers it,
	// and "alive" here only means "serving", which is the same bar a
	// real request is held to.
	ProbePath string

	// ProbeTimeout bounds one probe. Set before Start. Short on
	// purpose: a healthy backend answers in milliseconds, and a probe
	// that waited the 5s request timeout would only delay recovery.
	ProbeTimeout time.Duration

	// Probe outcomes, for metrics. Counted, never read by a decision.
	mProbeOK   atomic.Int64
	mProbeFail atomic.Int64
}

func New(reg *registry.Registry) *Check {
	return &Check{
		reg:          reg,
		backends:     make(map[string]*backendState),
		ProbePath:    "/",
		ProbeTimeout: time.Second,
	}
}

// Observe feeds a completed request's outcome in and updates the
// backend's probation state. It also writes dead/alive through to the
// Registry via c.reg.SetHealthy, kept in sync for visibility; Decide()
// asks c.Healthy directly, so this package stays the one authority.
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
		// A result for a backend discovery has already deleted: a
		// request that picked it in the instant before it was drained.
		// Creating state for it would leave a ghost the probe loop
		// tries forever.
		if _, known := c.reg.Get(backendID); !known {
			return false
		}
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
		// Ignored. Healthy() is false for a dead backend, so nothing
		// new is routed here: this result belongs to a request sent
		// before the death, and only the active probe may bring the
		// backend back (see the package doc). It must not restart the
		// cooldown either, or a slow backend's stale failures would
		// keep pushing its probe back.
	}
	return recovered
}

// Remove forgets backendID's health state. Called by discovery when a
// backend leaves the pool.
func (c *Check) Remove(backendID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.backends, backendID)
}

// Start runs the active-probe loop until ctx is done. Call once, after
// ProbePath and ProbeTimeout are set.
//
// A 1s tick rather than a timer per backend: the cooldown is 10s, so a
// probe goes out at most a second late, and one loop is far simpler to
// reason about than N timers that each need cancelling on recovery.
func (c *Check) Start(ctx context.Context) {
	client := &http.Client{
		Timeout: c.ProbeTimeout,
		// A fresh connection per probe. A pooled one would test a
		// socket opened before the backend died, not whether the
		// backend accepts new connections now.
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	probe := func(addr string) bool { return httpProbe(client, addr, c.ProbePath) }

	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				for _, id := range c.dueForProbe() {
					go c.runProbe(id, probe)
				}
			}
		}
	}()
}

// dueForProbe returns the dead backends whose cooldown has elapsed and
// marks them probing, so the next tick does not pick them again.
func (c *Check) dueForProbe() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var due []string
	for id, s := range c.backends {
		if s.state == stateDead && !s.probing && time.Since(s.lastTransition) > cooldown {
			s.probing = true
			due = append(due, id)
		}
	}
	return due
}

// runProbe sends one probe to backendID and applies the verdict.
// The probe runs with c.mu NOT held: it takes up to ProbeTimeout,
// and every routing decision needs c.mu.
func (c *Check) runProbe(backendID string, probe func(addr string) bool) {
	b, ok := c.reg.Get(backendID)
	healthy := ok && probe(b.Address)
	if c.finishProbe(backendID, healthy) && c.OnRecover != nil {
		c.OnRecover(backendID) // outside c.mu, same rule as Observe
	}
}

// finishProbe records a probe's verdict under c.mu and reports whether
// the backend recovered.
func (c *Check) finishProbe(backendID string, healthy bool) (recovered bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	s, ok := c.backends[backendID]
	if !ok {
		return false // removed by discovery while the probe was out
	}
	s.probing = false
	if s.state != stateDead {
		return false // nothing else moves a dead backend today; defensive
	}
	s.lastTransition = time.Now() // either way: a new cooldown, or a new healthy spell
	if !healthy {
		c.mProbeFail.Add(1)
		return false
	}
	c.mProbeOK.Add(1)
	s.state = stateHealthy
	s.continuousErrors = 0
	c.reg.SetHealthy(backendID, true)
	log.Printf("health: %s dead -> healthy (active probe succeeded)", backendID)
	return true
}

// httpProbe is the probe itself: GET path on addr. Healthy means an
// HTTP response that is not 502/503/504, the same rule listener's
// record() applies to a real request, so a probe never holds a backend
// to a different bar than traffic does. A 404 passes: the process is
// up and serving, which is all "alive" means here.
func httpProbe(client *http.Client, addr, path string) bool {
	req, err := http.NewRequest(http.MethodGet, "http://"+addr+path, nil)
	if err != nil {
		return false
	}
	req.Header.Set("User-Agent", "snix-healthcheck")
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	switch resp.StatusCode {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return false
	}
	return true
}

// Collectors exposes probe outcomes to Prometheus.
func (c *Check) Collectors() []prometheus.Collector {
	counter := func(result string, v *atomic.Int64) prometheus.Collector {
		return prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name:        "snix_health_probes_total",
			Help:        "Active probes of dead backends, by result. ok = the backend came back.",
			ConstLabels: prometheus.Labels{"result": result},
		}, func() float64 { return float64(v.Load()) })
	}
	return []prometheus.Collector{counter("ok", &c.mProbeOK), counter("fail", &c.mProbeFail)}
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
// backend with an active probe in flight. Reported separately because
// on a dashboard, "dead and waiting" and "being tested right now" are
// different situations. A probe lasts at most ProbeTimeout, so at a 5s
// scrape interval it is often not caught at all.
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
		if s.probing {
			return "half_open"
		}
		return "dead"
	default:
		return "healthy"
	}
}

// Healthy reports whether a backend should currently receive traffic:
// anything but dead. Probation still gets traffic, because the trial
// needs it to measure a success rate. A dead backend gets none, even
// after its cooldown; the active probe decides when it comes back.
func (c *Check) Healthy(backendID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	s, ok := c.backends[backendID]
	if !ok {
		return true // never observed yet, no reason to exclude it
	}
	return s.state != stateDead
}
