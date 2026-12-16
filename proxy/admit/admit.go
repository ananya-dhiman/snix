// Package admit is admission control: deciding whether a request is
// allowed into the proxy at all, and the bounded wait it may do first.
//
// Why this exists. Snix already *prefers* lightly loaded backends —
// Score multiplies a backend's latency by (outstanding + 1), so load
// pushes traffic sideways. But preference is soft: when every backend
// is saturated there is no sideways left, and nothing in the proxy
// says "stop". It accepts the next request, and the next, and queues
// them inside the backend's own accept queue and Go's scheduler,
// where the proxy cannot see them, cannot time them out, and cannot
// tell a client the truth. Latency then grows without bound while
// throughput stays flat: every client waits longer for the same
// number of answers per second. That is the failure this package
// exists to make impossible.
//
// The shape, and what was rejected:
//
//   - A per-backend *limit* (MaxConn), but a single *shared* queue.
//     The rejected alternative is HAProxy's per-server queue, where a
//     waiting request is already committed to one backend. For an
//     adaptive proxy that is self-harm: the request sits behind the
//     stalled backend it was assigned to while a sibling goes idle.
//     A per-server queue earns its place only with session affinity,
//     which Snix does not have. So waiters are anonymous, and a
//     waiter that wakes up re-runs Decide from scratch — the ranking
//     may well have changed while it slept, and that is the point.
//
//   - A queue at all, rather than rejecting the moment the pool is
//     full. Envoy splits these into two circuit breakers for a
//     reason (max_requests vs max_pending_requests). Rejecting
//     immediately is simpler and strictly safer under *sustained*
//     overload — but sustained overload is the rare case. The common
//     case is a burst: arrivals briefly exceed service, capacity
//     frees up a few milliseconds later, and a reject-only policy
//     turns every burst into client-visible errors for work it could
//     have done. A queue absorbs bursts. It cannot absorb overload,
//     and must not pretend to, which is what the timeout is for.
//
//   - Bounding the queue by *time* (QueueTimeout), with depth
//     (MaxQueue) as a memory guard rather than the real control.
//     Depth is the wrong knob: the delay a queue of depth D adds
//     depends on the service rate, so the same D is harmless at
//     2,000 req/s and catastrophic at 50. A deadline is the thing
//     the client actually cares about, and it is invariant to rate.
//
//   - The queue deadline is carved out of the request's existing
//     budget, never added to it. The listener's requestTimeout is
//     the total a client may wait; queue time is a slice of it. The
//     alternative — an additive queue timeout — builds a system that
//     does work nobody is waiting for any more, which is strictly
//     worse than shedding, because it costs capacity and produces
//     nothing.
//
// Invariant that must not be broken: queue time is NOT part of a
// backend's latency sample. backendinfo's EWMA is measured from
// RoundTrip, and Score already multiplies it by the in-flight count.
// Folding queue delay into the EWMA would count load twice and make
// the ranking oscillate.
package admit

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"snix/proxy/backendinfo"
	"snix/proxy/handler"
	"snix/proxy/registry"

	"github.com/prometheus/client_golang/prometheus"
)

// The three ways Acquire can refuse. All three end as a 503 to the
// client, but they are different events and the benchmark needs them
// apart: ErrQueueTimeout means the pool was busy and the request waited
// its whole budget, ErrQueueFull means the proxy was already holding
// as many waiters as it is willing to, and handler's own errors mean
// there was nowhere to send it in the first place.
var (
	ErrQueueTimeout = errors.New("admit: queue deadline passed before a slot freed")
	ErrQueueFull    = errors.New("admit: queue already at MaxQueue")
)

// backstop is a safety net, not the wakeup mechanism. Waiters are
// woken by an actual release (see released); this only bounds the
// damage if a wakeup is ever lost.
//
// It used to be 2ms and it used to be the primary mechanism, and that
// was measured to be a serious mistake on 28 Nov 2026. Polling every
// 2ms meant each of up to MaxQueue waiters allocated a timer and
// re-ran Decide 500 times a second: at 256 waiters that is ~128,000
// timer allocations and, because Decide calls Healthy, Full and Score
// per backend, something like 750,000 acquisitions of backendinfo's
// mutex every second — the same mutex Record needs to finish a
// request.
//
// The consequence was a closed loop with the controller. Polling
// burned CPU and lock time, which inflated the measured RoundTrip
// latency, which lowered the gradient, which shrank the limit, which
// made the queue longer, which added waiters, which burned more CPU.
// The limit converged — reliably, from any starting value — on a
// number that was mostly a measurement of the queue's own overhead.
// A load shedder whose cost scales with how much it is shedding is
// the one thing a load shedder must not be.
//
// Now one token per release wakes exactly one waiter, so total
// wakeups per second track throughput rather than waiter count.
const backstop = 50 * time.Millisecond

// Limits is the admission configuration. Zero MaxConn disables
// admission control entirely, so every existing benchmark can be
// re-run against the old behaviour by leaving it unset.
type Limits struct {
	// MaxConn is how many requests may be in flight to one backend.
	//
	// Under LimitFixed it is the limit. Under LimitAdaptive it is
	// only the starting value, and each backend's limit then moves
	// independently from its own measured latency — see
	// proxy/limit. The gate itself does not care which: it asks
	// backendinfo for a slot and is told yes or no.
	MaxConn int

	// Mode selects fixed, adaptive, or no limit at all. Passed
	// straight through to backendinfo, which enforces it.
	Mode backendinfo.LimitMode

	// MaxQueue caps waiters across the whole proxy. A memory and
	// goroutine guard, not the latency control — see package doc.
	MaxQueue int

	// QueueTimeout is the longest a request may wait for a slot,
	// clamped to whatever is left of the request's own deadline.
	QueueTimeout time.Duration
}

// Gate is the admission gate. One per proxy; safe for concurrent use.
//
// It owns no counts of its own: outstanding lives in backendinfo,
// because the check ("is this backend full?") and the increment
// ("it is now one fuller") have to happen under one lock or N
// concurrent requests all see the same free slot and all take it.
// Gate holds only the waiters.
type Gate struct {
	info *backendinfo.BackendInfo
	h    *handler.Handler
	lim  Limits

	// notify carries one token per freed slot: a waiter takes a token
	// and tries for the slot. Buffered to MaxQueue so a release never
	// blocks and a burst of releases is not collapsed into one
	// wakeup, which is what a depth-1 channel did.
	//
	// A token can go stale (the waiter that takes it loses the race,
	// or the slot is taken by a fresh arrival). That costs one extra
	// wakeup and nothing else, which is why this is cheaper than
	// making the signal exact.
	notify chan struct{}

	// waiting is the current queue depth, checked against
	// lim.MaxQueue. Atomic rather than mutex-guarded because it is
	// only ever incremented by its own waiter and decremented by the
	// same one.
	waiting atomic.Int64

	// Benchmark instrumentation, same deal as listener's counters:
	// counted, logged, never read by a decision.
	MAdmittedFast atomic.Int64 // got a slot without waiting
	MQueued       atomic.Int64 // had to wait at least once
	MAdmittedSlow atomic.Int64 // waited, then got in
	MQueueTimeout atomic.Int64 // waited out the budget -> 503
	MQueueFull    atomic.Int64 // refused without waiting -> 503
	MNoRoom       atomic.Int64 // TryAcquire said no: optional work skipped
}

// New builds the gate and wires it to backendinfo: the limit has to
// live next to the counter it limits, and the release notification
// has to come from whoever does the decrementing (Record / Fail /
// Abandon).
//
// Called once at startup, before Serve. Writing info.MaxConn and
// info.OnRelease after requests are in flight is a data race.
func New(info *backendinfo.BackendInfo, h *handler.Handler, lim Limits) *Gate {
	depth := lim.MaxQueue
	if depth < 1 {
		depth = 1
	}
	g := &Gate{info: info, h: h, lim: lim, notify: make(chan struct{}, depth)}
	info.MaxConn = lim.MaxConn
	info.Mode = lim.Mode
	info.OnRelease = g.released
	return g
}

// released is backendinfo's OnRelease hook: a slot just came free, so
// wake one waiter if any. Non-blocking by construction — it runs on
// the request path of whichever request just finished, and must never
// make that request wait on a queue it is not part of.
func (g *Gate) released() {
	select {
	case g.notify <- struct{}{}:
	default:
		// Every waiter already has a token outstanding, so there is
		// nobody left to wake. Dropping it is correct, not lossy.
	}
}

// Acquire returns a backend this request is allowed to use, having
// reserved one of its slots. The caller MUST eventually release that
// slot exactly once, by way of backendinfo's Record, Fail or Abandon —
// the same three calls that already decrement outstanding.
//
// It blocks only when every healthy backend is full, and never for
// longer than min(QueueTimeout, what remains of ctx).
//
// Steps: compute the deadline, then loop — decide, try to take a
// slot, wait for one to free, re-decide.
func (g *Gate) Acquire(ctx context.Context, r *http.Request) (registry.Backend, error) {
	if g.lim.Mode == backendinfo.LimitOff {
		backend, err := g.h.Decide(r)
		if err != nil {
			return registry.Backend{}, err
		}
		// Still has to go through Acquire rather than being waved
		// past: with no limit it cannot fail, but it is what counts
		// the request as in flight, and Score's whole in-flight term
		// depends on that.
		g.info.Acquire(backend.ID)
		g.MAdmittedFast.Add(1)
		return backend, nil
	}

	// Carved out of the request's own budget, never added to it. If
	// ctx expires sooner than QueueTimeout, ctx wins — there is no
	// point waiting for a slot the client will not be around to use.
	deadline := time.Now().Add(g.lim.QueueTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}

	queued := false
	for {
		backend, err := g.h.Decide(r)
		switch {
		case err == nil:
			if g.info.Acquire(backend.ID) {
				if queued {
					g.MAdmittedSlow.Add(1)
				} else {
					g.MAdmittedFast.Add(1)
				}
				return backend, nil
			}
			// Decide said there was room and Acquire found none:
			// another request took the slot in between. Expected, not
			// an error — Full is advisory and Acquire is the
			// authority. Fall through and wait like anyone else.
		case errors.Is(err, handler.ErrAllFull):
			// The pool is healthy and busy. This is the one refusal
			// worth waiting out.
		default:
			// Nothing healthy, or everything scoring +Inf. No amount
			// of waiting improves an unhealthy pool, so this goes
			// straight back as a 503.
			return registry.Backend{}, err
		}

		if !queued {
			// MaxQueue of 0 or less means no queue at all: shed the
			// moment the pool is full. That is the reject-only policy
			// this design argued against, kept reachable because it
			// is the other half of the benchmark — "a queue absorbs
			// bursts" is a claim, and this is what it is measured
			// against.
			if g.lim.MaxQueue <= 0 {
				g.MQueueFull.Add(1)
				return registry.Backend{}, ErrQueueFull
			}
			if int(g.waiting.Add(1)) > g.lim.MaxQueue {
				g.waiting.Add(-1)
				g.MQueueFull.Add(1)
				return registry.Backend{}, ErrQueueFull
			}
			queued = true
			g.MQueued.Add(1)
			defer g.waiting.Add(-1)
		}

		// Wait for a slot, but never past the deadline. The timer runs
		// for the whole remaining budget rather than one poll
		// interval, so a waiter that is not woken costs one timer per
		// wait instead of one every few milliseconds.
		wait := time.Until(deadline)
		if wait > backstop {
			wait = backstop
		}
		if wait <= 0 {
			g.MQueueTimeout.Add(1)
			return registry.Backend{}, ErrQueueTimeout
		}

		timer := time.NewTimer(wait)
		select {
		case <-g.notify:
			timer.Stop()
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			g.MQueueTimeout.Add(1)
			return registry.Backend{}, ErrQueueTimeout
		}
	}
}

// TryAcquire is the non-blocking form, for work that is optional: a
// a hedge or a retry. It never queues.
//
// That asymmetry is the same one DecideFallback already draws. A real
// request has to go somewhere, so it may wait. A hedge exists only to
// spend spare capacity, so "there is no spare capacity" is a complete
// answer — and a hedge that queued would be the purest form of the
// feedback loop the hedge budget exists to prevent: extra load
// admitted precisely because the pool is too busy to answer.
//
// MNoRoom is counted on failure so a benchmark can tell "the trigger
// never fired" from "it fired and there was no capacity". Shared by
// hedges and retries, since both are optional work asking the same
// question.
func (g *Gate) TryAcquire(backend registry.Backend) bool {
	if g.info.Acquire(backend.ID) {
		return true
	}
	g.MNoRoom.Add(1)
	return false
}

// Stats is one line of admission counters for the metrics log.
func (g *Gate) Stats() string {
	return fmt.Sprintf(
		"admit: fast=%d queued=%d admitted-after-wait=%d queue-timeout=%d queue-full=%d no-room=%d waiting=%d",
		g.MAdmittedFast.Load(), g.MQueued.Load(), g.MAdmittedSlow.Load(),
		g.MQueueTimeout.Load(), g.MQueueFull.Load(), g.MNoRoom.Load(),
		g.waiting.Load())
}

// Collectors exposes the admission counters to Prometheus, read from
// the same atomics Stats prints.
//
// queue_timeout + queue_full is the shed rate: requests refused
// because the pool was busy, not sick.
func (g *Gate) Collectors() []prometheus.Collector {
	const help = "Admission decisions by result. queue_timeout and queue_full are sheds (503 because the pool was busy)."
	counter := func(result string, v *atomic.Int64) prometheus.Collector {
		return prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name:        "snix_admission_total",
			Help:        help,
			ConstLabels: prometheus.Labels{"result": result},
		}, func() float64 { return float64(v.Load()) })
	}
	return []prometheus.Collector{
		counter("fast", &g.MAdmittedFast),
		counter("admitted_after_wait", &g.MAdmittedSlow),
		counter("queue_timeout", &g.MQueueTimeout),
		counter("queue_full", &g.MQueueFull),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "snix_queue_waiting",
			Help: "Requests currently waiting for a backend slot.",
		}, func() float64 { return float64(g.waiting.Load()) }),
	}
}
