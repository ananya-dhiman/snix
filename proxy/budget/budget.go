// Package budget caps speculative work — hedges today, retries later —
// as a share of real traffic, using a token bucket.
//
// Why a global cap at all: every other hedge gate looks at a single
// request. None of them can see "I am now hedging on everything."
// A fully healthy pool that is uniformly slow trips the latency
// threshold on every request, doubles its own traffic, gets slower,
// and trips harder — a feedback loop no per-request check can break,
// because nothing is unhealthy. The cap breaks it without asking why
// hedges are firing.
//
// Why a token bucket rather than a rolling window: no ticker, no
// bucket rotation, and a burst allowance falls out for free. Same
// shape as Envoy's and gRPC's retry budgets.
package budget

import "sync"

// Budget is a token bucket: serving ordinary requests earns the right
// to spend extra ones. Safe for concurrent use.
type Budget struct {
	mu     sync.Mutex
	tokens float64
	ratio  float64 // tokens earned per request — 0.05 means a 5% ceiling
	max    float64 // burst ceiling, so a long quiet period can't bank unlimited hedges
}

// New returns a Budget allowing ratio (e.g. 0.05 for 5%) of requests
// to be hedged, bursting up to max hedges back-to-back.
//
// It starts empty on purpose. A proxy that has served nothing has
// earned nothing, and the cold-start window is exactly where latency
// estimates are least trustworthy.
func New(ratio, max float64) *Budget {
	return &Budget{ratio: ratio, max: max}
}

// Credit records one ordinary request. Call once per request,
// regardless of what happens to it.
func (b *Budget) Credit() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tokens += b.ratio
	if b.tokens > b.max {
		b.tokens = b.max
	}
}

// Allow spends a token if one is available, reporting whether the
// caller may do the extra work. False means over budget: do not
// hedge, let the original attempt finish on its own.
func (b *Budget) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// Tokens reports the current balance, for instrumentation only. No
// decision should read this — use Allow, which is atomic with the
// spend.
func (b *Budget) Tokens() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.tokens
}
