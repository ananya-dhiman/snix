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

**Result:** p99 78ms vs round robin's 182ms, same degraded-backend scenario — see Benchmark.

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

## Benchmark — hedged requests

Different scenario, because `Score` already solves the degraded-backend case: here **both**
backends are healthy and fast (10ms +/- 3ms) but each has a 5% chance of a 400ms spike. A spike
is not a property of a backend, so no amount of ranking can route around it — the backend you
would pick anyway is the one that stalls. 20 concurrent clients, 15s, threshold 4x the route's
expected latency.

| | Hedging off | Hedging on |
|---|---|---|
| requests | 9,453 | 20,278 |
| throughput | 630.2 req/s | 1,351.9 req/s |
| p50 | 11ms | 11ms |
| p95 | 408ms | 19ms |
| p99 | 413ms | 63ms |
| max | 417ms | 414ms |

**Cost:** 910 hedges across 18,869 requests — 4.8% extra backend load for a 21x better p95. The
hedge won 862 of 910 races; the primary came back first 48 times, which is the threshold sitting
close to right rather than far too low.

**Why `max` barely moves:** `Stale()` blocks hedging until a (backend, route) cell has 5 fresh
samples, so the first ~30 requests of a run cannot be hedged. A spike landing in that window pays
full price. Deliberate — a backend with no fresh data needs a real sample, or its score never
updates — but it is what sets `max`.

**Same limitation as the baseline:** `loadgen` is closed-loop, so part of the throughput gain is
workers freed from stalls rather than backends going faster.
