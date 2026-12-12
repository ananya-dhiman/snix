<p align="center">
  <img src="snix-banner.svg" alt="snix" width="560">
</p>

<h3 align="center">An adaptive reverse proxy in Go</h3>

<p align="center">
  Sends each request to the fastest healthy backend <i>for that route</i>, works out each
  backend's capacity from latency alone, and degrades honestly under overload.
</p>

<p align="center">
  <b>p99 254ms vs 4.65s</b> unlimited under overload ·
  <b>5× better p99</b> on random stalls ·
  <b>black hole out of rotation in ~2s</b>
</p>

---

## Contents

- [How it works](#how-it-works)
- [Architecture](#architecture)
- [Results at a glance](#results-at-a-glance)
- [Fault injection (Docker)](#fault-injection-docker)
- [Backpressure and the adaptive limit](#backpressure-and-the-adaptive-limit)
- [Hedged requests](#hedged-requests)
- [Per-route scoring](#per-route-scoring)
- [Edge cases and the rules they produced](#edge-cases-and-the-rules-they-produced)
- [Known gaps](#known-gaps)
- [Running it](#running-it)

## How it works

| Mechanism | What it does |
|---|---|
| **Scoring** | `score = latency × (in-flight + 1)`, with latency as a peak EWMA per **(backend, route)**. Lowest score wins. |
| **Health check** | 3 errors in a row puts a backend on probation. Under 80% success across the next 20 requests marks it dead. After a 10s cooldown, one request is let through as a half-open probe. |
| **Hedging** | A request still unanswered at 4× its expected latency is raced against a second backend. The first *success* wins. Capped at 5% of requests. |
| **Retry** | A failed attempt (transport error, 502, 504) fails over once to a different backend. Capped at 10%. A 503 is never retried. |
| **Backpressure** | Each backend gets a concurrency limit inferred from latency. Overflow waits up to 200ms in one shared queue. Anything that still doesn't fit gets an honest 503. |

The adaptive limit compares each route's best recent latency with its current latency. Work
can't get *faster*, so any time above the best is time spent queueing, and the limit shrinks.
The backend doesn't have to cooperate at all.

## Architecture

```mermaid
flowchart LR
  C(["Client"])
  subgraph PROC["snix process"]
    L["Listener<br>blocks: accept()"]
    A["Admit gate<br>blocks: queue wait ≤ 200ms"]
    H["Handler<br>Decide / DecideFallback"]
    INFO[("BackendInfo<br>latency · in-flight · limits<br>guard: b.mu")]
    HC[("Health check<br>probation state<br>guard: c.mu")]
    BUD[("Budgets<br>hedge 5% · retry 10%")]
  end
  B(["Backends b1 … b5"])

  C -- request --> L
  L -- acquire slot --> A
  A -- pick backend --> H
  H -- score, full? --> INFO
  H -- healthy? stable? --> HC
  L -- spend token --> BUD
  L -- forward / hedge / retry --> B
  L -- record / fail / abandon --> INFO
  L -- observe outcome --> HC
  HC -. "OnRecover: reset" .-> INFO

  classDef thread fill:#1a7bb5,stroke:#333,color:#fff
  classDef state fill:#4caf50,stroke:#333,color:#111
  classDef external fill:#f3a6f0,stroke:#333,color:#111
  class L,A,H thread
  class INFO,HC,BUD state
  class C,B external
```

Every request ends in exactly one of `Record`, `Fail` or `Abandon`. Anything else would leak its
slot, and the backend would read as one request fuller forever.

## Results at a glance

| Scenario | Without | With snix | Section |
|---|---|---|---|
| Overload, 2,000 req/s on ~1,400 capacity | goodput 163/s, p99 4.94s | **goodput 1,375/s, p99 252ms** | [Backpressure](#backpressure-and-the-adaptive-limit) |
| 5% random 400ms stalls | p99 413ms | **p99 78ms** for 4.6% extra load | [Hedging](#hedged-requests) |
| Routes that differ per backend | 1,439 req/s | **1,740 req/s** (+21%) | [Per-route](#per-route-scoring) |
| Black hole (`docker pause`) | 29 × 502, never detected in 30s | **6 × 502 in 71,875, dead in ~2s** | [Faults](#fault-injection-docker) |
| Hard kill + restart | — | **1 × 502 in 49,783**, p99 59ms | [Faults](#fault-injection-docker) |
| Degraded backend vs round robin | p99 182ms | p99 78ms | *historical* ¹ |

¹ Round robin no longer exists in the code. That number comes from the old sleep-only harness,
can't be reproduced, and isn't comparable with the Docker numbers. It's kept as the record of
what scoring bought when it was introduced: 359 → 1,608 req/s, p99 182 → 78ms, max 1.32s → 105ms.

## Fault injection (Docker)

Five **identical** backends in containers (1 CPU each, ports 9001–9005) with the proxy running
natively on the host, at 900 req/s on an 80/20 `/cheap`+`/expensive` mix. The containers are
identical on purpose: a real pool is one deployment whose members diverge because of their
*environment*, so any difference in limits was caused by the fault.

**Final results** (after the 12 Dec fixes):

| Fault | What clients saw | What snix did |
|---|---|---|
| **One backend throttled** 1.0 → 0.15 CPU | goodput 907/s, **0% shed** | its gradient → 0.09, limit → floor; the other four held at 4–7 (gradient 0.80–0.96) |
| **Hard kill**, restart 16s later | **1 × 502 in 49,783**, p99 59ms | 25 retries, 25 saved; probation → dead in ~1s; back 20s after the kill as a **cold start** (limit 2 → 7 over ~15s) |
| **Whole pool throttled** to 0.3 CPU | goodput 642/s, 28% shed, **p99 held at 251ms** | every limit → floor (2) within one 5s sample; 11,397 shed, **0 retried** |
| **Black hole** (`docker pause`) for 45s | **6 × 502 in 71,875 (0.008%)**, p99 59ms | probation **~1s** after the pause, dead at **~2s**; back as a cold start after unpause |

### Black hole: the fault the proxy couldn't see

`docker pause` freezes a backend with its socket open, so nothing is refused and nothing is
answered. **Before the fix:**

- Every number snix keeps is written when a request **completes**. A frozen backend completes
  nothing, so its state froze exactly as it was (`n=2785 rtt=5.7 g=0.87 peak=6.8`), and the
  ranking still rated it the *fastest* backend in the pool.
- Only the `(in-flight + 1)` term moved traffic away. It's the one input that changes when a
  request *starts*.
- The limit couldn't detect the black hole, but it did **contain** it to ~6 swallowed requests at a time.
- Hedging rescued all of them (**619 fired, 619 won by the hedge**), but each beaten primary was
  silently abandoned, so the **health checker heard nothing**. After 30s, `Stale()` turned
  hedging off for good. Result: 29 × 502 in ~50,000.

**The fix:** a primary beaten by a hedge now counts as a health failure. It was already 4× late
*and* a sibling answered first. The existing 3-in-a-row rule filters out one-off stalls.
Result: probation in ~1s, dead in ~2s, 6 × 502, and the 30s `Stale()` cliff is never reached.
No new signal was needed. Hedging had the evidence all along; it just wasn't passing it on.

### Recovery is a cold start

A backend back from dead used to resume the limit frozen at its death (4–5). If it comes back
*smaller*, the controller then has to walk a stale-high limit down, which is the direction it
converges worst. Now dead → healthy resets the limit to the floor and clears the backend's
latency data. In-flight counts are kept, because requests sent before the reset still have to
release their slots. Passing probation doesn't trigger a reset, since that backend never stopped serving.

### Correlated slowness: the limit got there before the hedge budget

The 5% hedge budget exists for a uniformly slow pool, but with all five throttled it was
**never touched**: bucket full, 0 refusals. Only 24 hedges fired, and **151 were refused because
there was no target**, since every backend was at its limit. "No backend has a free slot" is an
earlier signal than "I've hedged too much". The budget stays as a second line of defence.

### Harness facts that change the numbers

- **`-cpu-frac=0.2` is load-bearing.** With all-sleep work, a CPU limit is invisible: cutting
  1.0 → 0.1 CPU moved median latency from 5ms to only 6ms. With all-CPU work, the correct limit is ~1,
  which is the controller's own floor. A fifth keeps the right limit at 4–7.
- **Pool capacity is ~1,400 req/s.** Docker numbers aren't comparable with the pre-Docker runs
  (2,000–2,500 req/s). Allow **10–20s of settle** time, because the limit starts at the floor and climbs.

## Backpressure and the adaptive limit

The load driver is **open loop**: arrivals run on a clock with Poisson gaps, and latency is timed from each
request's *scheduled* arrival. A closed-loop test can't overload anything, so it can't measure capacity.

Heterogeneous pool (16 workers + 4 workers), 2,000 req/s offered against ~1,400 capacity,
measured after 30s of sustained overload:

| Config | Goodput | p50 | p99 | b1 limit | b2 limit |
|---|---|---|---|---|---|
| `-limit off` | **163/s** | 2.5s | **4.94s** | — | — |
| `-limit fixed -maxconn 16` | 1,348/s | 106ms | 265ms | 16 | 16 |
| `-limit fixed -maxconn 4` | 539/s | 108ms | 252ms | 4 | 4 |
| `-limit adaptive` | **1,375/s** | 105ms | 252ms | **17** | **4** |

- **`off` collapses.** 92% of requests blow the client's 5s timeout while throughput stays
  pinned at the offered rate. Watch **goodput**, not throughput.
- **No fixed number works.** 16 oversubscribes the 4-worker backend 4×, and 4 starves the 16-worker
  backend and costs 61% of goodput.
- **Adaptive finds both, 17 and 4**, and slightly beats the best hand-tuned value.
- **It always starts at the floor.** The first window defines "no queueing", so seeding high
  locks in queueing as normal. Seeded at 48 on a pool with capacity ~16, it stalled at 25/23. From the floor it lands at
  15–17 every time. The cost is a ramp of under 13s.
- **`-limit-probe` is the latency/throughput dial** (growth = `Probe × √limit`, equilibrium
  `g = 1 − Probe/√limit`):

  | Probe | 0.25 | **0.5** (default) | 1.0 | 2.0 | 4.0 |
  |---|---|---|---|---|---|
  | Goodput | 992/s | **1,398/s** | 1,386/s | 1,366/s | 1,384/s, p99 432ms, limits 63/62 |

  At 4.0 the probe swamps the signal and can't tell 16 workers from 4.

## Hedged requests

Two healthy backends (10ms ± 3ms), each with a 5% chance of a 400ms stall. A stall belongs to the
request, not the backend, so ranking can't avoid it. 20 clients, 15s, mean of 3 runs:

| | Hedging off | Hedging on |
|---|---|---|
| throughput | 645 req/s | 1,257 req/s |
| p50 | 11ms | 11ms |
| **p99** | **413ms** | **78ms** |
| max | 415ms | 416ms |

- **Cost:** ~806 hedges per ~17,500 requests, which is **4.6% extra load** for a 5× better p99. The hedge
  won ~95% of races.
- **Threshold sweep:** 2× fires on normal jitter (1,059 hedges where ~20 were expected, −9%
  throughput). 4×, 8× and 16× all fire at the real stall rate, so 4× is the default.
- **p95 isn't reportable here.** It sits on the 5% stall boundary and measured 28ms, 408ms and
  409ms across three identical runs. p99 was 413ms in every run.
- **max barely moves** because `Stale()` blocks hedging until a cell has 5 fresh samples.
- The client is closed-loop here, so part of the throughput gain comes from freed workers.

## Per-route scoring

Backends are identical on `/cheap` (5ms) and differ only on `/expensive` (50ms vs 200ms), with 16
workers each, 60 clients, hedging off, mean of 3 runs:

| | One EWMA per backend | Per (backend, route) |
|---|---|---|
| throughput | 1,439 req/s | **1,740 req/s** |
| `/cheap` p50 / p99 | 24 / 113ms | **11 / 49ms** |
| `/expensive` p50 / p99 | **74** / 307ms | 106 / **210ms** |
| traffic split b1/b2 | 76% / 24% | 24% / 76% |

One number can only say "backend 2 is slower, so send it less of everything". Per-route scoring puts 87% of
`/expensive` on the backend that does it in 50ms and fills the other with cheap work it's
equally good at. The trade-off is that `/expensive` p50 gets worse, because expensive work is
concentrated where it's cheapest.

## Edge cases and the rules they produced

| Case | Rule |
|---|---|
| A dead backend refuses in microseconds, faster than any healthy reply | The first **success** wins a race, not the first result |
| Hedge into a backend on probation, or into the half-open probe | Hedge targets need `Stable()`, not just `Healthy()` |
| Retrying the proxy's own 503s | Never retry a 503: that would be a retry storm against a full pool |
| A frozen backend completes nothing, so its stats freeze | A primary **beaten by a hedge** counts as a health failure |
| A **healthy** backend that stalls 5% of the time | Needs 3 lost races *in a row*, about 1 in 8,000. Any success resets the count |
| A backend that's **steadily** slow | Never hedged: the 4× threshold is against *its own* normal |
| A backend that **suddenly** gets slower and stays slow | May get a short probation until its normal catches up. Seen once (b3), passed 100% of 20 |
| A backend stalling ~30% of the time | Can lose 3 in a row, fail probation and be removed. Arguably correct, but a judgment call |
| A recovered backend resuming a stale limit | Dead → healthy is a **cold start**: limit at the floor, latency data cleared |
| Correlated slowness | The limit stops hedges before the budget does; the budget is the second line of defence |
| The queue adding to the request's timeout | Queue wait is carved *out of* the request timeout, never added to it |

## Known gaps

- **A client hang-up is blamed on the backend.** When the client disconnects, in-flight requests
  end with `context canceled`, which counts as a backend error. One dead load generator put three
  healthy backends on probation.
- **Half-open lets in ~4–6 requests, not one.** Against a black hole, each one waits the full 5s.
- **`route` is the raw path**, so the latency map grows without bound on a real URL space.
- **Unexplained SIGKILLs** of the proxy or load generator, about 3 times on a memory-tight host,
  with no OOM record.
- `registry.UpdateLoad` is a stub.

## Running it

```sh
cd docker && make build && make up        # five backends, waits for healthy
cd .. && go run ./proxy -backends "$(cd docker && make -s pool)" -limit adaptive

go run ./loadgen -url http://localhost:8090 -routes "/cheap=80,/expensive=20" \
  -rate 900 -settle 15s -d 60s
```

Faults (target `b5` by default): `make pause`, `make kill`, `make recover`,
`make throttle CPUS=0.15`, `make throttle-all CPUS=0.3`, then `make reset`. The full runbook
and harness gotchas are in [`docker/README.md`](docker/README.md).

Check the load generator's `no-response` count before believing anything else: a nonzero value
usually means the proxy died. Stop a background proxy with SIGTERM, not SIGINT, which a
non-interactive shell ignores for background jobs.
