// Package listener is the Main Listener: accepts client connections,
// asks Handler for a decision per request, forwards to the chosen
// backend, relays the response back.
package listener

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"snix/proxy/backendinfo"
	"snix/proxy/budget"
	"snix/proxy/handler"
	"snix/proxy/healthcheck"
	"snix/proxy/registry"
)

type Listener struct {
	addr string
	h    *handler.Handler
	info *backendinfo.BackendInfo
	hc   *healthcheck.Check

	transport      *http.Transport
	requestTimeout time.Duration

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
}

// logMetrics prints the hedge counters every 5s for the duration of a
// benchmark run. Instrumentation, not part of the proxy proper.
func (l *Listener) logMetrics() {
	for range time.Tick(5 * time.Second) {
		log.Printf("hedge: reqs=%d skipped=%d fired=%d no-budget=%d no-fallback=%d won-primary=%d won-hedge=%d tokens=%.1f",
			l.mRequests.Load(), l.mSkipped.Load(), l.mFired.Load(),
			l.mNoBudget.Load(), l.mNoFallback.Load(), l.mWonPrimary.Load(),
			l.mWonHedge.Load(), l.Budget.Tokens())
		log.Printf("hedge: first-answer-was-an-error=%d", l.mLostToError.Load())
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

	l.info.Start(backend.ID)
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
		return false
	}

	l.info.Record(backendID, route, res.latency)
	l.hc.Observe(backendID, res.latency, nil)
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

// settle is record plus relay: the single-attempt path, where there
// is no second answer to fall back on.
func (l *Listener) settle(w http.ResponseWriter, backend registry.Backend, route string, res attemptResult) {
	if l.record(backend.ID, route, res) || res.resp != nil {
		if res.resp == nil {
			http.Error(w, "backend unreachable", http.StatusBadGateway)
			return
		}
		// A failed-but-answered attempt still gets passed through, so
		// the client sees the backend's own 503 rather than a 502
		// invented here.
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
func (l *Listener) resolve(w http.ResponseWriter, route string,
	first registry.Backend, res attemptResult,
	other registry.Backend, otherCh <-chan attemptResult, cancelOther context.CancelFunc) {

	if l.record(first.ID, route, res) {
		// Clean answer: cancel the loser and hand it to discard.
		cancelOther()
		go l.discard(other.ID, otherCh)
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

func New(addr string, h *handler.Handler, info *backendinfo.BackendInfo, hc *healthcheck.Check) *Listener {
	connectTimeout := 2 * time.Second
	return &Listener{
		addr: addr,
		h:    h,
		info: info,
		hc:   hc,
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
	}
}

// ServeHTTP handles one client request: ask Handler for a decision,
// forward to the chosen backend, relay the response back.
func (l *Listener) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	backend, err := l.h.Decide(r)
	if err != nil {
		// Failure mode: all backends down.
		log.Printf("503: %v", err)
		http.Error(w, "no healthy backend available", http.StatusServiceUnavailable)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), l.requestTimeout)
	defer cancel()

	// hedgeable() covers method and body (see its doc).
	//
	// Stale() gates the rest: a backend with no fresh latency data
	// needs a real answer to refresh it. Hedging away from it would
	// mean its score never updates, so it stays at the top of the
	// ranking while quietly degrading.
	l.mRequests.Add(1)
	l.Budget.Credit() // every request earns a fraction of a hedge
	if !l.Hedge || !hedgeable(r) || l.info.Stale(backend.ID, r.URL.Path) {
		l.mSkipped.Add(1)
		res := l.attempt(ctx, backend, r)
		l.settle(w, backend, r.URL.Path, res)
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
		l.settle(w, backend, r.URL.Path, res)
		return
	case <-timer.C:
	}

	fallback, err := l.h.DecideFallback(r, backend.ID)
	if err != nil {
		l.mNoFallback.Add(1)
		// Nowhere worth hedging to — pool too degraded, or no other
		// candidate. Wait the primary out, exactly as if no timer had
		// fired.
		l.settle(w, backend, r.URL.Path, <-primaryCh)
		return
	}

	// Budget is checked last, once a hedge is actually about to be
	// sent. Checking it earlier spent a token on hedges that were
	// then abandoned for want of a fallback, which quietly held the
	// realised hedge rate below the configured ceiling — and starved
	// the bucket exactly when a degraded pool recovered and hedging
	// began to pay again.
	if !l.Budget.Allow() {
		l.mNoBudget.Add(1)
		l.settle(w, backend, r.URL.Path, <-primaryCh)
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
		l.resolve(w, r.URL.Path, backend, res, fallback, hedgeCh, cancelHedge)
	case res := <-hedgeCh:
		l.mWonHedge.Add(1)
		l.resolve(w, r.URL.Path, fallback, res, backend, primaryCh, cancelPrimary)
	}
}

// discard cleans up after a losing attempt. It closes the response
// body if one arrived, since a body left open holds its pooled
// connection out of circulation, and drops the backend's in-flight
// count via Abandon.
//
// Deliberately not Record/Fail/Observe: losing a race is not a
// backend failure and not a latency sample. Feeding it to Observe
// would push a perfectly healthy backend toward probation every time
// it came second.
func (l *Listener) discard(backendID string, ch <-chan attemptResult) {
	res := <-ch
	if res.resp != nil {
		res.resp.Body.Close()
	}
	l.info.Abandon(backendID)
}

// Serve blocks in Accept() — http.Server's own accept loop.
func (l *Listener) Serve() error {
	go l.logMetrics() // instrumentation, see logMetrics

	srv := &http.Server{
		Addr:    l.addr,
		Handler: l,
	}
	log.Printf("listening on %s", l.addr)
	return srv.ListenAndServe()
}
