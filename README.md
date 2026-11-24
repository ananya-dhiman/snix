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

Plus **hedging**: a request that passes 4× its route's expected latency is raced against a
second backend, first answer wins. Covers the case ranking cannot — a one-off stall on the
backend that was correctly chosen.

**Result:** p99 78ms vs round robin's 182ms on a degraded backend, and 63ms vs 413ms on random
400ms stalls — see Benchmark.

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
