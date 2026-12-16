// Package listener is the Main Listener: accepts client connections,
// asks Handler for a decision per request, forwards to the chosen
// backend, relays the response back.
package listener

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"snix/proxy/admit"
	"snix/proxy/backendinfo"
	"snix/proxy/budget"
	"snix/proxy/handler"
	"snix/proxy/healthcheck"
	"snix/proxy/metrics"
	"snix/proxy/registry"

	"github.com/prometheus/client_golang/prometheus"
)

type Listener struct {
	addr string
	h    *handler.Handler
	info *backendinfo.BackendInfo
	hc   *healthcheck.Check
	gate *admit.Gate

	transport      *http.Transport
	requestTimeout time.Duration

	// srv is built once in New and never reassigned, so Serve (on its
	// own goroutine) and the signal path (StopKeepAlives, Shutdown)
	// can both use it without a lock: http.Server is safe for that.
	srv *http.Server

	// Hedge turns the hedge race on and off at runtime, so the same
	// scenario can be benchmarked both ways. Set from proxy/main.go's
	// -hedge flag; off means every request takes the single-attempt
	// path.
	Hedge bool

	// HedgeThreshold overrides defaultHedgeThresholdMultiplier for a
	// benchmark run. Zero means use the default.
	HedgeThreshold float64

	// Budget caps hedges as a share of traffic. Set by New; replace it
	// from main.go to benchmark a different ceiling.
	Budget *budget.Budget

	// Retry turns failover on and off at runtime, the same way Hedge
	// does, so the same fault can be benchmarked both ways.
	Retry bool

	// RetryBudget caps retries, and is deliberately a *separate*
	// bucket from Budget rather than a share of the same one.
	//
	// They signal different things. Hedging firing often means the
	// pool is slow; retrying often means the pool is breaking. Share
	// one bucket and a merely-slow pool drains it on hedges — then a
	// backend actually dies and there are no tokens left to fail over
	// with. The coupling bites at exactly the moment it must not.
	RetryBudget *budget.Budget

	// Metrics records request and attempt latency for Prometheus. Nil
	// is valid and records nothing. Set from main.go before Serve.
	Metrics *metrics.Metrics

	// Benchmark instrumentation only — counted, logged every 5s by
	// Serve, never read by any routing decision. Rip out once the
	// hedge threshold is tuned.
	mRequests    atomic.Int64
	mSkipped     atomic.Int64
	mFired       atomic.Int64
	mNoFallback  atomic.Int64
	mWonPrimary  atomic.Int64
	mWonHedge    atomic.Int64
	mNoBudget    atomic.Int64
	mLostToError atomic.Int64
	mNoRoom      atomic.Int64 // hedge wanted, backend at its limit
	mBeaten      atomic.Int64 // primaries that lost to a hedge, reported to healthcheck
	mShed        atomic.Int64 // 503 because the pool was full, not sick

	mRetried       atomic.Int64 // failover attempts actually sent
	mRetrySaved    atomic.Int64 // failovers that turned a 5xx into a success
	mRetryNoTarget atomic.Int64 // nowhere healthy to fail over to
	mRetryNoTime   atomic.Int64 // not enough client budget left
	mRetryNoRoom   atomic.Int64 // fallback at its concurrency limit
	mRetryNoBudget atomic.Int64 // over the retry token ceiling
}

// logMetrics prints the hedge counters every 5s for the duration of a
// benchmark run. Instrumentation, not part of the proxy proper.
func (l *Listener) logMetrics() {
	for range time.Tick(5 * time.Second) {
		log.Printf("hedge: reqs=%d skipped=%d fired=%d no-budget=%d no-fallback=%d won-primary=%d won-hedge=%d tokens=%.1f",
			l.mRequests.Load(), l.mSkipped.Load(), l.mFired.Load(),
			l.mNoBudget.Load(), l.mNoFallback.Load(), l.mWonPrimary.Load(),
			l.mWonHedge.Load(), l.Budget.Tokens())
		log.Printf("hedge: first-answer-was-an-error=%d no-room=%d shed=%d beaten-reported=%d",
			l.mLostToError.Load(), l.mNoRoom.Load(), l.mShed.Load(), l.mBeaten.Load())
		log.Printf("retry: sent=%d saved=%d no-target=%d no-time=%d no-room=%d no-budget=%d tokens=%.1f",
			l.mRetried.Load(), l.mRetrySaved.Load(), l.mRetryNoTarget.Load(),
			l.mRetryNoTime.Load(), l.mRetryNoRoom.Load(), l.mRetryNoBudget.Load(),
			l.RetryBudget.Tokens())
		log.Print(l.gate.Stats())
		log.Printf("backends: %s", l.info.Snapshot())
		for _, b := range l.h.Backends() {
			log.Printf("  %s%s", b, l.info.Debug(b))
		}
	}
}

// defaultHedgeThresholdMultiplier is how many times a route's
// ExpectedLatency a primary request is allowed to run before a hedge
// fires. Overridable per-run via proxy/main.go's -hedge-threshold
// flag, because this number has to be found by benchmark, not reason.
//
// 4.0, from a sweep on 13 Nov 2026 (base 10ms +/- 3ms jitter, 5%
// chance of a 400ms spike). At 2x the threshold lands at ~24ms on an
// 11ms route, which is inside normal jitter: 1,059 hedges fired where
// the real spike rate predicted ~20, costing 9% throughput and
// tripling p99 to 37ms. From 4x up, fires match the actual spike
// count. 8x and 16x measured the same, so 4x is the lowest value that
// stops firing on noise.
const defaultHedgeThresholdMultiplier = 4.0

// attemptResult is one backend attempt's outcome, passed back over a
// channel so ServeHTTP can race more than one at once.
type attemptResult struct {
	resp    *http.Response
	latency time.Duration
	err     error
}

// hopByHop headers describe one TCP connection rather than the
// message carried over it (RFC 7230 6.1). A proxy holds two
// connections — client to proxy, proxy to backend — so copying these
// from one onto the other is always wrong.
//
// The concrete bite: a backend answering "Connection: close" means
// "I am closing my connection to you". Relayed to the client, Go's
// server honours it and tears down the *client's* keep-alive, which
// then pays a fresh TCP handshake per request. Forwarding Upgrade is
// the same class of error: it advertises a protocol switch this
// proxy will not perform.
var hopByHop = []string{
	"Connection",
	"Proxy-Connection",
	"Keep-Alive",
	"Proxy-Authenticate",
	"Proxy-Authorization",
	"Te",
	"Trailer",
	"Transfer-Encoding",
	"Upgrade",
}

// stripHopByHop deletes the per-connection headers from h. The
// Connection header is itself a list of further header names to treat
// as hop-by-hop ("Connection: close, X-Internal"), so those go first,
// before Connection itself is removed.
func stripHopByHop(h http.Header) {
	for _, v := range h.Values("Connection") {
		for _, name := range strings.Split(v, ",") {
			if name = strings.TrimSpace(name); name != "" {
				h.Del(name)
			}
		}
	}
	for _, name := range hopByHop {
		h.Del(name)
	}
}

// hedgeable reports whether this request may be sent twice.
//
// GET is the idempotency half of the answer. The other half is the
// body: r.Clone shares the original's Body rather than copying it, so
// two attempts would read one reader — the first drains and closes
// it, the second fails with "invalid Read on closed Body". A bodyless
// GET has nothing to share, but a GET *with* a body is legal HTTP and
// real search APIs send one, so the method alone is not enough.
func hedgeable(r *http.Request) bool {
	if r.Method != http.MethodGet {
		return false
	}
	return r.Body == nil || r.Body == http.NoBody
}

// retriable reports whether this request may be sent a second time
// *after* the first attempt has already failed.
//
// Deliberately not hedgeable(), even though the two look alike. A
// hedge fires two attempts **concurrently**, so both really can
// execute and idempotency is non-negotiable. A retry is sequential
// and only happens once the first attempt has demonstrably failed,
// which is a strictly weaker requirement. Reusing hedgeable() here
// would import hedging's stricter rule into a place that does not
// need it.
//
// Two conditions, and the first is the one that actually bites:
//
//   - No body. r.Clone *shares* the body reader rather than copying
//     it, so the first attempt drains and closes it and the second
//     gets "invalid Read on closed Body". Retrying anything with a
//     body requires buffering the whole body in memory first, which
//     breaks streaming and costs memory proportional to body size
//     times concurrency. That is a feature with its own trade-off,
//     named in scope and not built here.
//
//   - An idempotent method, per RFC 9110 9.2.2: performing it twice
//     has the same effect as once. That is a wider set than GET —
//     PUT and DELETE qualify too, and excluding them bought nothing.
//
// POST and PATCH are absent for now rather than on principle. The
// proxy cannot know whether a given POST is idempotent; the person
// who wrote the backend can, and nobody else can. So the intended
// answer is a per-route opt-in flag they control, the way Envoy's
// retry_on and HAProxy's option redispatch work — not a permanent
// assumption made here on their behalf. Moot until body buffering
// lands, since a POST almost always has a body.
//
// One exception worth naming and not taking: a *dial* failure proves
// the request was never read, so retrying it is provably not a
// duplicate and would be safe for any method at all (Envoy draws
// exactly this line with retry_on: connect-failure). Useless without
// body buffering, for the same reason.
func retriable(r *http.Request) bool {
	if r.Body != nil && r.Body != http.NoBody {
		return false
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete:
		return true
	default:
		return false
	}
}

// worthRetrying classifies a failed attempt by one question: did an
// application actually answer?
//
// HTTP already draws the line this needs. 4xx means the *request* is
// at fault, 5xx means the *server* is. So the proxy never has to
// judge the request itself — it could not anyway, it has no idea what
// the request means. It only has to notice whether a backend formed
// an opinion. A 404 is a considered answer from a healthy backend;
// every other backend runs the same code and will say the same thing,
// so a second attempt is pure waste. A connection refused is not an
// answer at all, and the request was never even read, so it cannot
// possibly be the request's fault.
//
//	Retry when nobody answered. Relay when somebody answered.
//
// The deliberate exclusions:
//
//   - 503: the backend honestly saying "I am full" — which now
//     includes Snix's own load-shed answer. Retrying a shed request
//     is the retry storm, in one line.
//   - 500: genuinely ambiguous, and nothing observable from out here
//     resolves it. It could be a transient fault or a deterministic
//     crash this exact request triggers every time. Default is not to
//     retry; the opt-in belongs with the person who knows which kind
//     of 500 theirs is.
//   - A timeout or cancellation: a timeout is a *slow* backend, which
//     is hedging's job, and by the time requestTimeout fires the
//     client's budget is spent — a retry would only lengthen the wait
//     for an answer nobody is still waiting for. It also makes a
//     poison request (one so expensive it times out everywhere) self-
//     limiting instead of load-amplifying.
func worthRetrying(res attemptResult) bool {
	if res.err != nil {
		return !errors.Is(res.err, context.DeadlineExceeded) &&
			!errors.Is(res.err, context.Canceled)
	}
	if res.resp == nil {
		return true
	}
	switch res.resp.StatusCode {
	case http.StatusBadGateway, http.StatusGatewayTimeout:
		return true // plumbing talking, not the application
	default:
		return false
	}
}

// attempt sends one request to backend and times it. Deliberately
// does not touch BackendInfo or healthcheck beyond Start() — Record,
// Fail, Observe, and Abandon are the caller's call, because a hedge
// race treats its winner and loser differently, and settle (below)
// is what applies whichever treatment fits.
func (l *Listener) attempt(ctx context.Context, backend registry.Backend, r *http.Request) attemptResult {
	outReq := r.Clone(ctx)
	outReq.URL.Scheme = "http"
	outReq.URL.Host = backend.Address
	outReq.RequestURI = "" // required when reusing an inbound request as an outbound one
	outReq.Close = false   // a client's Connection: close is about the client's connection, not ours
	stripHopByHop(outReq.Header)

	// No info.Start here: the slot was already reserved by
	// admit.Acquire (or TryAcquire for a hedge), which is where the
	// in-flight count went up. Incrementing again would double-count
	// the backend's load and leak the second one, since there is only
	// ever one release per attempt.
	start := time.Now()
	resp, err := l.transport.RoundTrip(outReq)
	return attemptResult{resp: resp, latency: time.Since(start), err: err}
}

// record runs a completed attempt's bookkeeping and reports whether
// the attempt counts as a success. It never touches the
// ResponseWriter, so a caller can decide the attempt failed and go
// looking for a better answer — which is the whole reason it is
// split from relay.
//
// The 502/503/504-counts-as-failure rule lives here and nowhere else.
func (l *Listener) record(backendID, route string, res attemptResult) bool {
	if res.err != nil {
		// Failure mode: backend dies mid-request / connect or request
		// timeout fires. A fast failure must not read as a fast,
		// healthy response — Fail() drops the in-flight count
		// without touching the latency estimate Record() would have
		// fed.
		l.info.Fail(backendID)
		l.hc.Observe(backendID, res.latency, res.err)
		l.Metrics.ObserveAttempt(backendID, false, res.latency)
		return false
	}

	// A 502/503/504 is a successful connection carrying bad news —
	// err is nil here even though the backend is failing. Without
	// this check, a backend erroring on every request would never
	// trip probation, since Observe only ever saw err == nil.
	backendFailed := res.resp.StatusCode == http.StatusBadGateway ||
		res.resp.StatusCode == http.StatusServiceUnavailable ||
		res.resp.StatusCode == http.StatusGatewayTimeout
	if backendFailed {
		l.info.Fail(backendID)
		l.hc.Observe(backendID, res.latency, fmt.Errorf("backend returned %d", res.resp.StatusCode))
		l.Metrics.ObserveAttempt(backendID, false, res.latency)
		return false
	}

	l.info.Record(backendID, route, res.latency)
	l.hc.Observe(backendID, res.latency, nil)
	l.Metrics.ObserveAttempt(backendID, true, res.latency)
	return true
}

// relay copies one attempt's response back to the client and closes
// its body. Call at most once per request — after this, the response
// is committed and no other attempt can be used.
func (l *Listener) relay(w http.ResponseWriter, res attemptResult) {
	defer res.resp.Body.Close()

	stripHopByHop(res.resp.Header)
	for k, vv := range res.resp.Header {
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(res.resp.StatusCode)
	io.Copy(w, res.resp.Body)
}

// retry makes one failover attempt on a different backend. Reports
// the attempt, the backend it went to, and whether it happened at
// all.
//
// Immediate failover, no backoff, no jitter — and that is a decision,
// not an omission. Backoff exists to give the *failed* thing time to
// recover, and this never goes back to it: it goes to a healthy
// sibling that is ready now. Waiting would be pure cost to a client
// still sitting there. Jitter de-synchronises many clients hammering
// one target; Snix is one process, and RetryBudget already caps total
// extra load. Retrying the *same* backend is the case that would need
// backoff, and it only makes sense when there is no sibling — at
// which point this is not a load balancer.
//
// Order of the gates below is deliberate. Target selection comes
// before the deadline check because the check needs to know which
// backend,
// and TryAcquire comes before the budget so a token is never spent on
// a retry that capacity then blocks — the same bug already fixed once
// on the hedge path. A slot taken and then refused by the budget is
// handed straight back with Abandon, which is the release that feeds
// neither the latency estimate nor probation.
func (l *Listener) retry(ctx context.Context, r *http.Request,
	failed registry.Backend, res attemptResult) (attemptResult, registry.Backend, bool) {

	var none registry.Backend
	if !l.Retry || !retriable(r) || !worthRetrying(res) {
		return attemptResult{}, none, false
	}

	// DecideExcluding, not DecideFallback: see that method's doc for
	// why the hedge's chooser is the wrong one here.
	fallback, err := l.h.DecideExcluding(r, failed.ID)
	if err != nil {
		l.mRetryNoTarget.Add(1)
		return attemptResult{}, none, false
	}

	// Enough of the client's own budget left for this to be worth
	// doing. If the fallback cannot plausibly answer in the time
	// remaining, the retry spends real capacity producing an answer
	// that arrives after the client has gone.
	if d, ok := ctx.Deadline(); ok {
		if time.Until(d) < l.info.ExpectedLatency(fallback.ID, r.URL.Path) {
			l.mRetryNoTime.Add(1)
			return attemptResult{}, none, false
		}
	}

	if !l.gate.TryAcquire(fallback) {
		l.mRetryNoRoom.Add(1)
		return attemptResult{}, none, false
	}
	if !l.RetryBudget.Allow() {
		l.info.Abandon(fallback.ID)
		l.mRetryNoBudget.Add(1)
		return attemptResult{}, none, false
	}

	l.mRetried.Add(1)
	return l.attempt(ctx, fallback, r), fallback, true
}

// settle is record plus relay for the single-attempt path, with one
// failover attempt when the first answer turns out not to be an
// answer at all.
//
// Retry is only possible here because record (bookkeeping) and relay
// (writing to the client) are separate calls. At the moment the
// failure is known, nothing has been sent to the client yet, so there
// is still a choice to make. That split was built for hedging; retry
// gets it for free.
func (l *Listener) settle(ctx context.Context, w http.ResponseWriter, r *http.Request,
	backend registry.Backend, res attemptResult) {

	route := r.URL.Path
	if l.record(backend.ID, route, res) {
		l.relay(w, res)
		return
	}

	if res2, fallback, ok := l.retry(ctx, r, backend, res); ok {
		if l.record(fallback.ID, route, res2) {
			l.mRetrySaved.Add(1) // a 502 the client never saw
			closeBody(res)
			l.relay(w, res2)
			return
		}
		// The retry failed too. Prefer whichever attempt actually
		// answered, and the second attempt is the fresher news.
		if res2.resp != nil {
			closeBody(res)
			l.relay(w, res2)
			return
		}
		closeBody(res2)
	}

	// A failed-but-answered attempt still gets passed through, so the
	// client sees the backend's own status rather than a 502 invented
	// here.
	if res.resp != nil {
		l.relay(w, res)
		return
	}
	http.Error(w, "backend unreachable", http.StatusBadGateway)
}

// resolve finishes a hedge race. first is whichever attempt answered
// first; other is the one still running.
//
// A fast *failure* must not win. Hedging is a latency optimisation,
// so adding a second attempt must never make a request's outcome
// worse than a single attempt would have been — and a backend that
// refuses the connection in microseconds answers faster than any
// healthy backend ever will. So a failed first answer is recorded
// (it really did fail) and then set aside, and resolve keeps waiting
// on the other attempt instead of relaying the error.
//
// otherIsPrimary says whether the attempt still running is the
// original request — true when the hedge answered first. Only then is
// losing evidence against the loser: see errBeatenByHedge.
func (l *Listener) resolve(w http.ResponseWriter, route string,
	first registry.Backend, res attemptResult,
	other registry.Backend, otherCh <-chan attemptResult, cancelOther context.CancelFunc,
	otherIsPrimary bool) {

	if l.record(first.ID, route, res) {
		// Clean answer: cancel the loser and hand it to discard.
		cancelOther()
		go l.discard(other.ID, otherCh, otherIsPrimary)
		l.relay(w, res)
		return
	}

	// First answer was a failure, so the other attempt is now the only
	// hope. Deliberately not cancelled — it is no longer a redundant
	// hedge, it is the request.
	l.mLostToError.Add(1)
	res2 := <-otherCh
	ok := l.record(other.ID, route, res2)

	switch {
	case ok:
		closeBody(res)
		l.relay(w, res2)
	case res2.resp != nil:
		// Both failed, but the second at least answered: pass its
		// status through rather than inventing a 502.
		closeBody(res)
		l.relay(w, res2)
	case res.resp != nil:
		l.relay(w, res)
	default:
		http.Error(w, "backend unreachable", http.StatusBadGateway)
	}
}

func closeBody(res attemptResult) {
	if res.resp != nil {
		res.resp.Body.Close()
	}
}

func New(addr string, h *handler.Handler, info *backendinfo.BackendInfo, hc *healthcheck.Check, gate *admit.Gate) *Listener {
	connectTimeout := 2 * time.Second
	l := &Listener{
		addr: addr,
		h:    h,
		info: info,
		hc:   hc,
		gate: gate,
		transport: &http.Transport{
			DialContext: (&net.Dialer{
				Timeout: connectTimeout,
			}).DialContext,
			// Go's default is 2 idle connections per host. Above two
			// concurrent requests to one backend, every attempt pays a
			// fresh TCP connect — and that connect time lands inside
			// time.Since(start), so it is measured as backend latency
			// and fed straight into the EWMA this whole design ranks
			// on. Any benchmark above 2 concurrent clients per backend
			// is measuring the pool, not the backend, without this.
			MaxIdleConnsPerHost: 64,
			MaxIdleConns:        256,
		},
		requestTimeout: 5 * time.Second,
		// 5% of traffic, bursting to 10 back-to-back. The ratio is
		// the Tail-at-Scale figure; the burst exists so a brief spell
		// of stalls is covered without banking hedges indefinitely.
		Budget: budget.New(0.05, 10),
		// Retries get their own, slightly more generous ceiling: a
		// retry is not speculative work, the first attempt really did
		// fail, so refusing one costs the client a request rather
		// than a few milliseconds. Still capped, because unbounded
		// retries are the textbook way to turn one dead backend into
		// an outage.
		RetryBudget: budget.New(0.10, 20),
	}
	l.srv = &http.Server{Addr: addr, Handler: l}
	return l
}

// ServeHTTP handles one client request: ask Handler for a decision,
// forward to the chosen backend, relay the response back.
//
// Order matters in the first two statements: the request's timeout
// budget is created *before* anything is decided, because the queue
// wait inside admit.Acquire has to be clamped against it. Decide
// first and time second, and the queue wait would sit outside the
// only deadline the client knows about.
func (l *Listener) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Timed from the very top, so queue wait is inside the number:
	// this is the client's view. The status is captured by wrapping w,
	// since every exit path below writes its own.
	start := time.Now()
	sw := &statusWriter{ResponseWriter: w, code: http.StatusOK}
	w = sw
	defer func() { l.Metrics.ObserveRequest(r.URL.Path, sw.code, time.Since(start)) }()

	ctx, cancel := context.WithTimeout(r.Context(), l.requestTimeout)
	defer cancel()

	// Returns a backend with a slot already reserved. Every path out
	// of this function must release that slot exactly once, via
	// Record, Fail or Abandon.
	backend, err := l.gate.Acquire(ctx, r)
	if err != nil {
		switch {
		case errors.Is(err, admit.ErrQueueTimeout), errors.Is(err, admit.ErrQueueFull):
			// Shed because the pool is busy, not because it is sick.
			// Logged apart from the failure case below and counted
			// separately, because "I refused work I could not do" and
			// "I have nowhere to send this" look identical to a client
			// and need to be told apart in a benchmark.
			//
			// No Retry-After: a constant value re-synchronises exactly
			// the clients just shed, which is the thundering herd that
			// jitter exists to break. A jittered one would be honest,
			// and is a deliberate non-goal for this scope.
			l.mShed.Add(1)
			http.Error(w, "backend pool at capacity", http.StatusServiceUnavailable)
		default:
			log.Printf("503: %v", err)
			http.Error(w, "no healthy backend available", http.StatusServiceUnavailable)
		}
		return
	}

	// hedgeable() covers method and body (see its doc).
	//
	// Stale() gates the rest: a backend with no fresh latency data
	// needs a real answer to refresh it. Hedging away from it would
	// mean its score never updates, so it stays at the top of the
	// ranking while quietly degrading.
	l.mRequests.Add(1)
	l.Budget.Credit()      // every request earns a fraction of a hedge
	l.RetryBudget.Credit() // and a fraction of a retry, from its own bucket
	if !l.Hedge || !hedgeable(r) || l.info.Stale(backend.ID, r.URL.Path) {
		l.mSkipped.Add(1)
		res := l.attempt(ctx, backend, r)
		l.settle(ctx, w, r, backend, res)
		return
	}

	// Each attempt gets its own cancel, derived from the shared
	// request-timeout ctx. One ctx for both would mean cancelling the
	// loser also killed the winner's body mid-io.Copy.
	primaryCtx, cancelPrimary := context.WithCancel(ctx)
	defer cancelPrimary()

	// Buffered, so the goroutine can hand back its result and exit
	// even when nobody is listening any more — an unbuffered channel
	// would leak the loser's goroutine forever.
	primaryCh := make(chan attemptResult, 1)
	go func() { primaryCh <- l.attempt(primaryCtx, backend, r) }()

	multiplier := l.HedgeThreshold
	if multiplier == 0 {
		multiplier = defaultHedgeThresholdMultiplier
	}
	threshold := time.Duration(float64(l.info.ExpectedLatency(backend.ID, r.URL.Path)) * multiplier)
	timer := time.NewTimer(threshold)
	defer timer.Stop()

	select {
	case res := <-primaryCh:
		// Answered inside the threshold: the common case, no hedge.
		l.settle(ctx, w, r, backend, res)
		return
	case <-timer.C:
	}

	fallback, err := l.h.DecideFallback(r, backend.ID)
	if err != nil {
		l.mNoFallback.Add(1)
		// Nowhere worth hedging to — pool too degraded, or no other
		// candidate. Wait the primary out, exactly as if no timer had
		// fired.
		l.settle(ctx, w, r, backend, <-primaryCh)
		return
	}

	// A hedge needs a slot on the fallback, and unlike a real request
	// it never waits for one: TryAcquire is non-blocking. A hedge
	// exists only to spend spare capacity, so "there is no spare
	// capacity" is a complete answer — and a hedge that queued would
	// be the purest form of the feedback loop the budget exists to
	// stop, extra load admitted precisely because the pool is too
	// busy to answer.
	if !l.gate.TryAcquire(fallback) {
		l.mNoRoom.Add(1)
		l.settle(ctx, w, r, backend, <-primaryCh)
		return
	}

	// Budget is checked after the slot, and the slot is handed back if
	// the budget refuses. Both orders have a flaw and this is the
	// cheaper one: checking the budget first spends a token on a hedge
	// that the limit then blocks, which is the bug already fixed once
	// here — it held the realised hedge rate below the configured
	// ceiling and starved the bucket exactly when a degraded pool
	// recovered. Holding a slot for the microsecond it takes to read a
	// token costs nothing by comparison.
	//
	// Abandon, not Fail: nothing failed, and Abandon is the release
	// that deliberately feeds neither the latency estimate nor
	// probation.
	if !l.Budget.Allow() {
		l.info.Abandon(fallback.ID)
		l.mNoBudget.Add(1)
		l.settle(ctx, w, r, backend, <-primaryCh)
		return
	}

	l.mFired.Add(1) // counts hedges actually sent

	hedgeCtx, cancelHedge := context.WithCancel(ctx)
	defer cancelHedge()
	hedgeCh := make(chan attemptResult, 1)
	go func() { hedgeCh <- l.attempt(hedgeCtx, fallback, r) }()

	// Whoever answers first is the winner and gets settled; the other
	// is cancelled and discarded.
	select {
	case res := <-primaryCh:
		l.mWonPrimary.Add(1)
		l.resolve(w, r.URL.Path, backend, res, fallback, hedgeCh, cancelHedge, false)
	case res := <-hedgeCh:
		l.mWonHedge.Add(1)
		l.resolve(w, r.URL.Path, fallback, res, backend, primaryCh, cancelPrimary, true)
	}
}

// discard cleans up after a losing attempt. It closes the response
// body if one arrived, since a body left open holds its pooled
// connection out of circulation, and drops the backend's in-flight
// count via Abandon.
//
// Never Record or Fail: a cancelled attempt is not a latency sample.
// Abandon is the release, exactly once, whatever happens next.
//
// beaten is true when the loser is the *primary*, which is reported
// to healthcheck as a failure — see errBeatenByHedge for why that is
// evidence and a losing hedge is not.
func (l *Listener) discard(backendID string, ch <-chan attemptResult, beaten bool) {
	res := <-ch
	if res.resp != nil {
		res.resp.Body.Close()
	}
	l.info.Abandon(backendID)
	if beaten {
		l.mBeaten.Add(1)
		l.hc.Observe(backendID, res.latency, errBeatenByHedge)
	}
}

// errBeatenByHedge is what healthcheck is told when a primary loses a
// hedge race. Decided 12 Dec 2026.
//
// Before this, a race loser was never reported, on the reasoning that
// coming second is not a failure. The black-hole experiment (28 Nov)
// showed the cost: against a paused backend the primary loses *every*
// race, each one was silently Abandoned, and healthcheck saw nothing
// at all for 30s while hedging hid the fault from it. The client was
// fine; the proxy learned nothing.
//
// Why a beaten primary is evidence: it had already run past 4x its
// route's expected latency (that is what fired the hedge) AND a
// sibling then answered first. A losing *hedge* is not — it only came
// second to a primary that was already late.
//
// Why this does not punish healthy backends: healthcheck only enters
// probation on 3 errors in a row, and any success in between resets
// the count. A backend stalling 5% of the time loses three races back
// to back about once in 8,000; a black hole loses every one, and is in
// probation after three.
var errBeatenByHedge = errors.New("primary beaten by hedge")

// Serve blocks in Accept() — http.Server's own accept loop — until
// Shutdown is called, then returns http.ErrServerClosed.
func (l *Listener) Serve() error {
	go l.logMetrics() // instrumentation, see logMetrics

	log.Printf("listening on %s", l.addr)
	return l.srv.ListenAndServe()
}

// StopKeepAlives makes every response from now on close its
// connection. The first step of a drain.
//
// Why it matters: an HTTP client reuses one connection for many
// requests, and whatever balanced that connection (kube-proxy, a cloud
// LB) chose this pod once, when it opened. Left alone, those clients
// keep sending down the pinned connection right up to the moment it is
// closed under them. Closing after each response makes them reconnect,
// and the reconnect is balanced again, onto a pod that is not leaving.
func (l *Listener) StopKeepAlives() {
	l.srv.SetKeepAlivesEnabled(false)
}

// Shutdown stops accepting, closes idle connections, and waits for
// in-flight requests to finish, or for ctx to expire. A hedge's losing
// attempt may still be releasing its slot in the background when this
// returns; that is bookkeeping only, and nobody is waiting on it.
func (l *Listener) Shutdown(ctx context.Context) error {
	return l.srv.Shutdown(ctx)
}

// statusWriter remembers the status code a response was sent with, so
// the request histogram can be labelled by it. Every exit path in
// ServeHTTP writes its own status (relay, http.Error), so the wrapper
// is the one place that sees them all.
type statusWriter struct {
	http.ResponseWriter
	code  int
	wrote bool
}

func (s *statusWriter) WriteHeader(code int) {
	if !s.wrote {
		s.code, s.wrote = code, true
	}
	s.ResponseWriter.WriteHeader(code)
}

// Write without WriteHeader means an implicit 200, which is already
// the default in code.
func (s *statusWriter) Write(b []byte) (int, error) {
	s.wrote = true
	return s.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach the real writer through
// this wrapper (for Flush, deadlines), per the net/http convention.
func (s *statusWriter) Unwrap() http.ResponseWriter { return s.ResponseWriter }

// Collectors exposes the counters logMetrics prints as Prometheus
// counters, read from the same atomics at scrape time. One metric
// name per mechanism, with result as a label, so one PromQL
// expression (sum by (result) (rate(...))) plots a whole mechanism's
// outcomes as a stacked graph.
func (l *Listener) Collectors() []prometheus.Collector {
	counter := func(name, help, result string, v *atomic.Int64) prometheus.Collector {
		return prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name:        name,
			Help:        help,
			ConstLabels: prometheus.Labels{"result": result},
		}, func() float64 { return float64(v.Load()) })
	}
	const hedgeHelp = "Hedge decisions by result. fired = hedges actually sent; won_* = which attempt answered first."
	const retryHelp = "Failover decisions by result. sent = retries actually made; saved = a 5xx the client never saw."
	return []prometheus.Collector{
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "snix_requests_admitted_total",
			Help: "Requests that got a backend slot (past admission control).",
		}, func() float64 { return float64(l.mRequests.Load()) }),

		counter("snix_hedges_total", hedgeHelp, "fired", &l.mFired),
		counter("snix_hedges_total", hedgeHelp, "won_primary", &l.mWonPrimary),
		counter("snix_hedges_total", hedgeHelp, "won_hedge", &l.mWonHedge),
		counter("snix_hedges_total", hedgeHelp, "no_budget", &l.mNoBudget),
		counter("snix_hedges_total", hedgeHelp, "no_room", &l.mNoRoom),
		counter("snix_hedges_total", hedgeHelp, "no_fallback", &l.mNoFallback),
		counter("snix_hedges_total", hedgeHelp, "first_answer_error", &l.mLostToError),

		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "snix_primaries_beaten_total",
			Help: "Primaries that lost a hedge race, reported to healthcheck as failures.",
		}, func() float64 { return float64(l.mBeaten.Load()) }),

		counter("snix_retries_total", retryHelp, "sent", &l.mRetried),
		counter("snix_retries_total", retryHelp, "saved", &l.mRetrySaved),
		counter("snix_retries_total", retryHelp, "no_target", &l.mRetryNoTarget),
		counter("snix_retries_total", retryHelp, "no_time", &l.mRetryNoTime),
		counter("snix_retries_total", retryHelp, "no_room", &l.mRetryNoRoom),
		counter("snix_retries_total", retryHelp, "no_budget", &l.mRetryNoBudget),

		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "snix_hedge_budget_tokens",
			Help: "Hedge tokens banked. Pinned at 0 under load means the 5% ceiling is binding.",
		}, l.Budget.Tokens),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "snix_retry_budget_tokens",
			Help: "Retry tokens banked. Pinned at 0 means failover is being refused.",
		}, l.RetryBudget.Tokens),
	}
}
