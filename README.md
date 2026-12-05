<div align="center">

<img src="logo.png" alt="snix logo" width="64">

<img src="snix-title.svg" alt="SNIX" width="220">

*Reverse proxy — design*

</div>

---

## What it does

Adaptive reverse proxy in Go. Routes each request to the healthiest, fastest backend for
*that specific route* — not round robin.

**Parameters:**
- Per-route latency per backend (peak EWMA)
- Outstanding requests per backend (in-flight count)
- Score = latency × (outstanding + 1)
- Health gate = success rate vs peers
- Per-backend concurrency cap, inferred from latency (no backend cooperation needed)

Plus **hedging**: a request that passes 4× its route's expected latency is raced against a
second backend, first answer wins. Covers the case ranking cannot — a one-off stall on the
backend that was correctly chosen.

Plus **backpressure**: each backend has a concurrency cap the proxy works out for itself from
latency inflation, overflow waits briefly in one shared queue, and what still does not fit gets
an honest 503. Without it the proxy accepts unbounded work and latency runs away while
throughput stays flat.

**Result:** p99 78ms vs round robin's 182ms on a degraded backend · 63ms vs 413ms on random
400ms stalls · p99 254ms vs 4.65s unlimited under overload, with the adaptive cap matching a
hand-tuned limit it was never told — see Benchmark.

## Component diagram

```mermaid
flowchart TB
 subgraph PROC["Reverse proxy process"]
        MAIN["Main Listener<br>blocks: accept()"]
        INFO["Backend Info"]
        HANDLER["Proxy Handler"]
        REGISTRY[("Backend Registry<br>guard: mu")]
  end
    REQUEST(["Request"]) --> MAIN
    MAIN <-- decision --> HANDLER
    MAIN -- start/record --> INFO
    HANDLER <-- score --> INFO
    REGISTRY -- healthy backends --> HANDLER
    MAIN -- forward --> B1(["Backend 1"]) & B2(["Backend 2"]) & BN(["Backend N"])

     MAIN:::process
     INFO:::process
     HANDLER:::process
     REGISTRY:::state
     REQUEST:::external
     B1:::external
     B2:::external
     BN:::external
    classDef external fill:#f3a6f0,stroke:#333,color:#111
    classDef process fill:#1a7bb5,stroke:#333,color:#fff
    classDef state fill:#4caf50,stroke:#333,color:#111
```

*Only one of the three `forward` edges fires per request — the one `decision` picked. Main Listener writes to Backend Info directly (`start`/`record`), separately from Handler reading a `score` from it — two different call paths into the same component.*

## Benchmark — round robin vs. score-based

Same scenario both runs: 20 concurrent clients, 15s, one backend degraded.

| | Round robin (baseline) | Score-based (now) |
|---|---|---|
| requests | 5,382 | 24,124 |
| throughput | 358.8 req/s | 1,608.3 req/s |
| p50 | 26ms | 11ms |
| p95 | 110ms | 15ms |
| p99 | 182ms | 78ms |
| max | 1.32s | 105ms |

## Benchmark — per-route scoring vs one number per backend

The scenario that isolates what route keying buys. Both backends are **identical on `/cheap`**
(5ms) and differ **only on `/expensive`** — 50ms on backend-1, 200ms on backend-2. Traffic is 80%
cheap, 20% expensive. Each backend serves at most 16 requests concurrently (`-workers 16`), so
misrouting costs queueing time instead of being free. 60 concurrent clients, 15s, hedging off.

**Mean of 3 runs per arm:**

| | One EWMA per backend | Per (backend, route) |
|---|---|---|
| throughput | 1,439 req/s | **1,740 req/s** |
| `/cheap` p50 | 24ms | **11ms** |
| `/cheap` p99 | 113ms | **49ms** |
| `/expensive` p50 | **74ms** | 106ms |
| `/expensive` p99 | 307ms | **210ms** |
| traffic split (b1/b2) | 76% / 24% | 24% / 76% |

**What the single number cannot say.** Backend-2 is not slow. It is *exactly as fast as
backend-1 on 80% of the traffic* and four times slower on the rest. Collapsed into one EWMA,
that reads as "backend-2 is slower", and the only move available is to send it less of
everything. Per-route keying can express the real shape — equal on `/cheap`, much worse on
`/expensive` — and route accordingly.

**Where the 21% throughput comes from.** Both arms end up using nearly all of both backends'
worker time; the difference is *which* backend does the expensive work. Per-route puts 87% of
`/expensive` on backend-1 at 50ms each and fills backend-2 with cheap work it is equally good at.
The single-number arm spills expensive requests onto backend-2 indiscriminately once the
in-flight term pushes back, and each one burns 200ms of capacity that backend-1 would have spent
in 50ms.

**The honest trade-off:** `/expensive` p50 is *worse* under per-route scoring (106ms vs 74ms),
because per-route deliberately concentrates expensive work on the backend that handles it best,
and it queues there. Its p99 is still better (210ms vs 307ms), `/cheap` improves on every
percentile, and total throughput is 21% higher. Concentrating a route on its best backend is the
intended behaviour, not a side effect.

**Why `-workers 16` matters to the result.** Without a concurrency bound each request gets its own
goroutine and a plain `Sleep`, so latency is independent of load and no amount of misrouting can
make a backend slower — the harm becomes invisible. The bound is what makes bad routing cost
something measurable, and it is the first step toward backends realistic enough to trust.

## Benchmark — backpressure and the adaptive concurrency limit

Every benchmark above is **closed loop**: N workers, each sending again only once the last
request answered. Offered load is therefore a *result* of the proxy's speed, not an input to it
— so a closed-loop test can never overload anything, and cannot measure capacity at all. This
section uses the **open-loop** driver instead: arrivals on a clock at a fixed rate, Poisson
gaps, latency timed from each request's *scheduled* arrival rather than its actual send (if the
generator falls behind, that delay belongs in the measurement — otherwise the percentiles look
best exactly when the system is worst).

The scenario is a **heterogeneous pool**, because that is the case no single hand-set number can
serve: `backend-1` has 16 workers, `backend-2` has 4. 2,000 req/s offered against a pool whose
real capacity is near 1,400, 80/20 `/cheap`+`/expensive` mix, measured after the overload has
been sustained for 30s.

| config | goodput | p50 | p99 | b1 limit | b2 limit |
|---|---|---|---|---|---|
| `-limit off` | **163/s** | 2.5s | **4.94s** | — | — |
| `-limit fixed -maxconn 16` | 1,348/s | 106ms | 265ms | 16 | 16 |
| `-limit fixed -maxconn 4` | 539/s | 108ms | 252ms | 4 | 4 |
| `-limit adaptive` | **1,375/s** | 105ms | 252ms | **17** | **4** |

**`off` is the failure the feature exists to fix, and it gets worse the longer it runs.** The
proxy accepts unbounded work and parks it where it cannot see it, time it out, or tell a client
the truth — the backends report peak concurrency in the thousands against 20 workers between
them. After 30s of overload, 92% of requests have exceeded the client's own 5s timeout and
goodput has collapsed to 163/s: a proxy doing the most work it has ever done and delivering
almost nothing. Throughput stays pinned at the offered rate the whole time, which is exactly why
throughput is the wrong thing to watch.

**Both fixed limits are wrong, in opposite directions.** 16 oversubscribes the 4-worker backend
by 4x; 4 starves the 16-worker one and costs 61% of goodput. One number cannot describe two
backends.

**The adaptive limit finds both** — 17 and 4 — and slightly beats the best hand-tuned value while
doing it. It infers each backend's capacity from latency alone: queueing inflates response time,
and work cannot get *faster*, so any time above a backend's own best is time spent waiting.
Compare the two and you know whether you have handed it more than it can hold, with no
cooperation from the backend required.

**It always starts at the floor and grows**, and the ramp is the operational cost: roughly 10-20s
from cold before the limits settle, during which the proxy is stricter than it needs to be. That
is deliberate. Seeding the limit near the expected answer was tried and is a trap — the first
latency measurement defines "no queueing", so a seed above real capacity records an
already-queueing backend as healthy and the limit never corrects. Measured: seeded at 48 on a
pool with capacity ~16, the limit stalled at 25/23 and the two backends disagreed; starting from
the floor it lands at 15-17 whichever seed is given. A bounded, self-correcting ramp beats
permanent, silent over-admission. A benchmark that does not allow for the ramp measures the
climb rather than the result.

**`-limit-probe` is the latency-versus-throughput dial.** The growth term is
`Probe x sqrt(limit)`, and without it a gradient of exactly 1.0 returns the same limit, so the
limit could only ever ratchet down. Its size also fixes the equilibrium
(`g = 1 - Probe/sqrt(limit)`), making it precisely how much queueing the controller will live
with. Swept on this pool: 0.25 -> 992/s goodput (too tight, 29% of goodput given away), 0.5 ->
1,398/s, 1.0 -> 1,386/s, 2.0 -> 1,366/s, 4.0 -> 1,384/s but p99 253ms -> 432ms **and both
backends settling at 63 and 62** — a probe that generous swamps the capacity signal and stops
distinguishing a 16-worker backend from a 4-worker one, which is the entire point. Goodput
plateaus from 0.5 up, so 0.5 is the default: the tightest limits that cost nothing.

**Goodput, not throughput.** Shedding keeps throughput pinned at the offered rate while goodput
collapses, so the load generator reports both; a run judged on throughput alone would rate the
`fixed 4` row as the equal of the others.

**Where the backpressure applies:** a per-backend in-flight cap, one shared queue (waiters are
anonymous and re-rank on wake, so a free slot anywhere is usable by whoever waited longest),
and a queue deadline carved out of the request's existing timeout rather than added to it — the
proxy never spends capacity finishing work whose client has already gone.

## Benchmark — fault injection (Docker)

Five identical backends in containers (`docker/`), proxy native on the host, faults injected at
runtime. 900 req/s, 80/20 `/cheap`+`/expensive`. Containers are identical on purpose: a real pool
is one deployment whose members diverge because of their *environment*, which is exactly what a
proxy has to infer capacity from.

| fault | what the client saw | what the proxy did |
|---|---|---|
| **one backend throttled** 1.0 → 0.15 cpu | goodput 907/s, **0% shed** | that backend's limit → floor, other four unchanged at 4–7 |
| **hard kill** + restart | **2 × 502 in 40,524 (0.005%)**, p99 unmoved at 57ms | 23 retries, 23 saved; excluded, then back in ~22s |
| **whole pool throttled** to 0.3 cpu | goodput 642/s, 28% shed, **p99 held at 251ms** | every limit → floor, hedging self-suppressed |
| **black hole** (`docker pause`) | 29 × 502 in ~50,000 (0.06%), p99 unmoved at 60ms | contained to ~6 swallowed requests at a time |

Three of those were predicted correctly. Two were not, and the misses were worth more.

### The black hole is invisible to the controller

`docker pause` freezes a backend with its socket open: nothing refused, nothing answered. I
expected latency to explode, the gradient to collapse, and the limit to quarantine it. Instead the
backend's entire controller state **froze byte for byte** — same sample count, same rtt, same
gradient, across every 5s sample for the rest of the run.

Every one of those numbers is written only on request *completion*. A black hole completes nothing,
so it generates **no data at all** — and no data is not the same as bad data. The limit could not
shrink, and the peak EWMA could not rise either, so the ranking still rated it the *fastest*
backend in the pool while it answered nothing.

What noticed instead was `(outstanding + 1)` in the score. In-flight climbed to 5–6, multiplying
its score sixfold, and that is what moved traffic away. That term looks like a soft
load-balancing nicety on top of the latency ranking; it is the only input that changes when a
request *starts* rather than finishes, which makes it the only mechanism here that can see a
backend that has stopped answering at all.

The concurrency limit still earned its place, just differently than expected: it cannot *detect* a
black hole, but it does *bound* it to L swallowed requests at a time instead of unbounded.
Containment without detection.

And the predicted weakness did land, 30 seconds late: hedging rescued nearly every black-holed
request (619 fired, 619 won by the hedge, zero by the primary) until `Stale()` — which refuses to
hedge a backend with no fresh latency data — began returning true. Then hedging switched off
permanently, because the thing that would refresh that data is a completed request. The protection
expires for the same reason it was needed.

### Under correlated slowness the limit preempts the hedge budget

The hedge budget exists specifically for the case where the whole pool is uniformly slow, so the
latency threshold trips on everything and traffic doubles. Throttling all five backends at once,
the budget was **never touched** — bucket still full, zero refusals. Only 24 hedges fired and 151
were refused for having no eligible target: with every backend at its limit and therefore full,
there was nowhere with spare capacity to hedge *into*.

"No backend has a free slot" turns out to be a stronger and earlier signal than "I have hedged too
much recently", so the concurrency limit does the budget's job and does it sooner. The budget stays
as a second line of defence, for the pool that is slow but not yet at its limit.

Retry stayed at zero throughout, which is the "never retry a 503" rule earning its keep: the proxy
shed 11,397 requests and retried none of them. Retrying its own load-shed answers is a retry storm
against a pool already at its ceiling.

## Benchmark — hedged requests

Different scenario, because `Score` already solves the degraded-backend case: here **both**
backends are healthy and fast (10ms ± 3ms jitter) but each has a 5% chance of a 400ms stall. A
stall is not a property of a backend, so no amount of ranking can route around it — the backend
you would correctly pick is the one that freezes. 20 concurrent clients, 15s, hedge threshold 4×
the route's expected latency.

**Mean of 3 runs per arm:**

| | Hedging off | Hedging on |
|---|---|---|
| throughput | 645 req/s | 1,257 req/s |
| p50 | 11ms | 11ms |
| p95 | see note | see note |
| **p99** | **413ms** | **78ms** |
| max | 415ms | 416ms |

**p99 is the honest number** — identical to the millisecond across all six runs (413/413/413 off,
65/71/97 on). **p95 is not reportable here:** stalls hit exactly 5% of requests, so p95 sits on
the boundary between the fast 95% and the stalled 5%. It measured 28ms, 408ms, 409ms across three
*identical* off runs — pure luck in how many requests stalled. p99 sits deep inside the stalled
band either way, so it measures the same thing every time.

**Cost:** ~806 hedges per run against ~17,500 requests — **4.6% extra backend load** for a 5×
better p99. The hedge won ~95% of races; the primary came back first ~40 times a run, which is
the threshold sitting close to right rather than far too low.

**A failed attempt never wins the race.** The first *result* is not the winner — the first
*success* is. A backend refusing a connection answers in microseconds, faster than any healthy
backend ever will, so taking the first result let a dead backend's error beat a healthy backend's
real response. Hedging is a latency optimisation; it must never make an outcome worse than one
attempt would have been. A failed first answer is recorded (it really did fail) and set aside,
and the race keeps waiting on the other attempt.

**Threshold, from a sweep:** 2× fires on normal jitter (threshold ~24ms on an 11ms route) — 1,059
hedges where the real stall rate predicted ~20, costing 9% throughput and tripling p99 to 37ms.
4×, 8× and 16× all fire at the real stall rate; 4× is the lowest that stops firing on noise, so
it is the default.

**Why `max` barely moves:** `Stale()` blocks hedging until a (backend, route) cell has 5 fresh
samples, so the first ~30 requests of a run cannot be hedged and a stall landing there pays full
price. Deliberate — a backend with no fresh data needs a real sample, or its score never
updates — but it is what sets `max`.

**Hedge targets are judged by `Stable()`, not `Healthy()`.** `Healthy()` means "eligible for
traffic" — it is true during probation, because the trial needs traffic to measure a success
rate, and true for a dead backend whose cooldown elapsed, because that one request *is* the
half-open probe. Neither is an invitation to hedge: optional work should not go to a backend
under suspicion, and a hedge that loses is only `Abandon`ed, so it would consume the half-open
probe without ever producing a verdict — leaving the dead backend a permanent hedge target.

**Same limitation as the baseline:** `loadgen` is closed-loop, so part of the throughput gain is
workers freed from stalls rather than backends going faster. Three runs is enough to show p99 is
stable, not enough to put error bars on throughput.
