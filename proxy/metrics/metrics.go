// Package metrics exposes snix's state to Prometheus.
//
// Why this exists. loadgen measures what one client saw over one run,
// and logMetrics prints text every 5s. Neither can answer a question
// across *time* — did the limit fall before or after p99 rose? — and
// neither exists when snix serves traffic loadgen did not generate.
// Prometheus scrapes these numbers on a fixed interval and keeps their
// history; Grafana draws it.
//
// Three kinds of number, three ways of getting them:
//
//   - Histograms (request and attempt latency) are observed on the
//     request path, once per request and once per attempt. That is the
//     only per-request cost this package adds.
//   - Counters reuse the atomics listener and admit already keep for
//     logMetrics. Exposed through CounterFuncs that read them at
//     scrape time, so counting stays exactly as cheap as it was.
//   - Per-backend gauges (limit, in-flight, health) are not tracked at
//     all: PoolCollector asks backendinfo and healthcheck at scrape
//     time. That is one lock hold per backend every few seconds,
//     instead of an update on every request.
//
// What this is NOT for: README numbers. A histogram p99 is
// interpolated inside a bucket ("somewhere between 200 and 250ms").
// loadgen keeps every sample and stays the source of truth for
// benchmarks; this is for watching behaviour.
package metrics

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"snix/proxy/backendinfo"
	"snix/proxy/handler"
	"snix/proxy/healthcheck"
)

// otherRoute labels every path not on the allowlist.
const otherRoute = "other"

// latencyBuckets, in seconds. Not Prometheus' DefBuckets, which jump
// .1 -> .25 -> .5: snix's interesting numbers (p99 ~59ms healthy,
// ~250ms under overload, the 200ms queue timeout) would each land in
// one wide bucket and come out of histogram_quantile as a straight
// interpolation. Denser between 50ms and 500ms, where the decisions
// happen; sparse above 1s, where a request is already lost.
var latencyBuckets = []float64{
	.001, .0025, .005, .01, .02, .035, .05, .075,
	.1, .15, .2, .25, .3, .4, .5, .75, 1, 2.5, 5,
}

// Metrics holds the request-path instruments. A nil *Metrics is valid
// and records nothing, so a Listener built without metrics (tests,
// benchmarks that want zero overhead) needs no special casing.
type Metrics struct {
	routes map[string]bool

	// What the client felt: from ServeHTTP entry to return, so it
	// includes queue wait, hedging and retry. Labelled by status code
	// because a 503 in 1ms and a 200 in 1ms are not the same event.
	request *prometheus.HistogramVec

	// What one backend did with one attempt, from RoundTrip start to
	// headers. The gap between this and request is time snix added,
	// mostly queueing: the most useful line on the dashboard.
	attempt *prometheus.HistogramVec
}

// New builds the instruments. routes is the allowlist for the route
// label: the raw path is unbounded (every /user/123 would be a new
// series, which is the classic way to take down a Prometheus server),
// so anything not listed is labelled "other".
func New(routes []string) *Metrics {
	m := &Metrics{routes: make(map[string]bool, len(routes))}
	for _, r := range routes {
		m.routes[r] = true
	}
	m.request = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "snix_request_duration_seconds",
		Help:    "Client-facing latency, queue wait included, by route and status code.",
		Buckets: latencyBuckets,
	}, []string{"route", "code"})
	m.attempt = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "snix_backend_attempt_duration_seconds",
		Help:    "One attempt against one backend, by result. Cancelled hedge-race losers are not observed.",
		Buckets: latencyBuckets,
	}, []string{"backend", "result"})
	return m
}

// Route maps a request path to its bounded label value.
func (m *Metrics) Route(path string) string {
	if m.routes[path] {
		return path
	}
	return otherRoute
}

// Routes returns the allowlist, for collectors that report per route.
func (m *Metrics) Routes() []string {
	out := make([]string, 0, len(m.routes))
	for r := range m.routes {
		out = append(out, r)
	}
	return out
}

// ObserveRequest records one finished client request.
func (m *Metrics) ObserveRequest(path string, code int, d time.Duration) {
	if m == nil {
		return
	}
	m.request.WithLabelValues(m.Route(path), strconv.Itoa(code)).Observe(d.Seconds())
}

// RemoveBackend drops backendID's attempt-latency series. Without it
// every pod that ever existed keeps a series until snix restarts, and
// the dashboard fills with dead IPs. The pool gauges need no cleanup:
// PoolCollector builds them from the live pool at each scrape.
func (m *Metrics) RemoveBackend(backendID string) {
	if m == nil {
		return
	}
	m.attempt.DeletePartialMatch(prometheus.Labels{"backend": backendID})
}

// ObserveAttempt records one attempt that was settled with record():
// ok means it counted as a success (not a transport error, not a
// 502/503/504).
func (m *Metrics) ObserveAttempt(backendID string, ok bool, d time.Duration) {
	if m == nil {
		return
	}
	result := "ok"
	if !ok {
		result = "error"
	}
	m.attempt.WithLabelValues(backendID, result).Observe(d.Seconds())
}

// Describe and Collect make Metrics itself a Collector, so main
// registers it in one call.
func (m *Metrics) Describe(ch chan<- *prometheus.Desc) {
	m.request.Describe(ch)
	m.attempt.Describe(ch)
}

func (m *Metrics) Collect(ch chan<- prometheus.Metric) {
	m.request.Collect(ch)
	m.attempt.Collect(ch)
}

// PoolCollector reports per-backend state, read at scrape time.
//
// It is an "unchecked" collector (Describe sends nothing) because the
// set of backends is not fixed. It is static today, but P4's
// discovery adds and removes them at runtime, and a checked collector
// would have to declare every series up front.
type PoolCollector struct {
	h       *handler.Handler
	info    *backendinfo.BackendInfo
	hc      *healthcheck.Check
	m       *Metrics
	limitOn bool

	inFlight *prometheus.Desc
	limit    *prometheus.Desc
	gradient *prometheus.Desc
	state    *prometheus.Desc
	expected *prometheus.Desc
}

// NewPoolCollector wires the collector to the state it reads.
// limitOn is false under -limit off, where there is no limit to
// report: exporting 0 would graph as "limit zero", the opposite of
// "unlimited".
func NewPoolCollector(h *handler.Handler, info *backendinfo.BackendInfo,
	hc *healthcheck.Check, m *Metrics, limitOn bool) *PoolCollector {

	return &PoolCollector{
		h: h, info: info, hc: hc, m: m, limitOn: limitOn,
		inFlight: prometheus.NewDesc("snix_backend_in_flight",
			"Requests outstanding to the backend. Must return to 0 when load stops, or a release site leaked a slot.",
			[]string{"backend"}, nil),
		limit: prometheus.NewDesc("snix_backend_limit",
			"Concurrency limit currently in force (fixed or adaptive).",
			[]string{"backend"}, nil),
		gradient: prometheus.NewDesc("snix_backend_gradient",
			"Adaptive controller gradient, best/current latency of the worst route. 1 = no queueing.",
			[]string{"backend"}, nil),
		state: prometheus.NewDesc("snix_backend_state",
			"1 for the backend's current health state, 0 for the others.",
			[]string{"backend", "state"}, nil),
		expected: prometheus.NewDesc("snix_backend_expected_latency_seconds",
			"The latency Score ranks on (peak EWMA, or the cold-start average), per allowlisted route.",
			[]string{"backend", "route"}, nil),
	}
}

func (c *PoolCollector) Describe(chan<- *prometheus.Desc) {}

func (c *PoolCollector) Collect(ch chan<- prometheus.Metric) {
	for _, id := range c.h.Backends() {
		ch <- prometheus.MustNewConstMetric(c.inFlight, prometheus.GaugeValue,
			float64(c.info.InFlight(id)), id)

		if c.limitOn {
			ch <- prometheus.MustNewConstMetric(c.limit, prometheus.GaugeValue,
				float64(c.info.Limit(id)), id)
		}
		if g, ok := c.info.Gradient(id); ok {
			ch <- prometheus.MustNewConstMetric(c.gradient, prometheus.GaugeValue, g, id)
		}

		current := c.hc.State(id)
		for _, s := range healthcheck.States {
			v := 0.0
			if s == current {
				v = 1
			}
			ch <- prometheus.MustNewConstMetric(c.state, prometheus.GaugeValue, v, id, s)
		}

		for _, route := range c.m.Routes() {
			ch <- prometheus.MustNewConstMetric(c.expected, prometheus.GaugeValue,
				c.info.ExpectedLatency(id, route).Seconds(), id, route)
		}
	}
}
