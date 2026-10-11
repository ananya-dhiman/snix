```
 ████  █   █  █████  █   █
█      ██  █    █    █   █
█      █ █ █    █     █ █
 ███   █  ██    █      █
    █  █   █    █     █ █
    █  █   █    █    █   █
████   █   █  █████  █   █
```

<img src="logo.png" alt="snix logo" width="120">

Reverse proxy — design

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
