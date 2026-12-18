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
- [Edge cases](#edge-cases)
- [Observability](#observability)
- [Running in a container](#running-in-a-container)
- [Finding backends by DNS](#finding-backends-by-dns)
- [Running on Kubernetes](#running-on-kubernetes)
- [Running it](#running-it)

## How it works

| Mechanism | What it does |
|---|---|
| **Scoring** | `score = latency × (in-flight + 1)`, with latency as a peak EWMA per **(backend, route)**. Lowest score wins. |
| **Health check** | 3 errors in a row puts a backend on probation. Under 80% success across the next 20 requests marks it dead. A dead backend gets no client traffic: after a 10s cooldown snix sends its own probe (`GET /`, 1s timeout), and only a successful probe brings it back. No client request is ever used as the test. |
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

| Scenario | Baseline | snix |
|---|---|---|
| Overload, 2,000 req/s on ~1,400 capacity | `-limit off`: goodput 163/s, p99 4.94s | **goodput 1,375/s, p99 252ms** |
| 5% random 400ms stalls | hedging off: p99 413ms | **p99 78ms**, 4.6% extra load |
| Routes that differ per backend | one EWMA per backend: 1,439 req/s | **1,740 req/s** (+21%) |
| Degraded backend *(historical ¹)* | round robin: p99 182ms | p99 78ms |

¹ Round robin no longer exists in the code. This was measured on the old sleep-only harness, can't
be reproduced, and isn't comparable with the Docker numbers.

## Fault injection (Docker)

Five identical backends in containers (1 CPU each), proxy running natively on the host, 900 req/s,
80/20 `/cheap`+`/expensive`, `-limit adaptive`.

| Fault | What clients saw | What snix did |
|---|---|---|
| **One backend throttled** 1.0 → 0.15 CPU | goodput 907/s, **0% shed** | its limit → floor (gradient 0.09); the other four held at 4–7 |
| **Hard kill**, restart after 16s | **1 × 502 in 49,783**, p99 59ms | 25 retries, 25 saved; dead in ~1s; back in ~20s, limit regrows 2 → 7 over ~15s |
| **Whole pool throttled** to 0.3 CPU | goodput 642/s, 28% shed, **p99 251ms** | every limit → floor; 24 hedges, 151 refused (no free slot); 0 shed requests retried |
| **Black hole** (`docker pause`, 70s) | **0 × 502 in 107,779**, p99 55ms, max 251ms | probation and dead in ~1s; 5 failed probes while frozen, each costing no client anything; back 1s after unpause |

Backends spend 20% of each request on real CPU (`-cpu-frac=0.2`) so CPU throttling actually bites.
Pool capacity is ~1,400 req/s. Allow 10–20s of settle time while the limits climb from the floor.

## Backpressure and the adaptive limit

Open-loop load (Poisson arrivals, latency timed from the scheduled arrival). Heterogeneous pool
(16 workers + 4 workers), 2,000 req/s offered against ~1,400 capacity, after 30s of overload:

| Config | Goodput | p50 | p99 | b1 limit | b2 limit |
|---|---|---|---|---|---|
| `-limit off` | **163/s** | 2.5s | **4.94s** | — | — |
| `-limit fixed -maxconn 16` | 1,348/s | 106ms | 265ms | 16 | 16 |
| `-limit fixed -maxconn 4` | 539/s | 108ms | 252ms | 4 | 4 |
| `-limit adaptive` | **1,375/s** | 105ms | 252ms | **17** | **4** |

The adaptive limit starts at the floor and settles in under 13s.

`-limit-probe` sweep (growth = `Probe × √limit`):

| Probe | 0.25 | **0.5** (default) | 1.0 | 2.0 | 4.0 |
|---|---|---|---|---|---|
| Goodput | 992/s | **1,398/s** | 1,386/s | 1,366/s | 1,384/s |
| Note | too tight | | | | p99 432ms, limits 63/62 |

## Hedged requests

Two healthy backends (10ms ± 3ms), each with a 5% chance of a 400ms stall. 20 clients, 15s,
4× threshold, mean of 3 runs:

| | Hedging off | Hedging on |
|---|---|---|
| throughput | 645 req/s | 1,257 req/s |
| p50 | 11ms | 11ms |
| **p99** | **413ms** | **78ms** |
| max | 415ms | 416ms |
| extra backend load | — | 4.6% (~806 hedges / ~17,500 requests) |

Threshold sweep: 2× fires on normal jitter (1,059 hedges, −9% throughput). 4×, 8× and 16× all
fire at the real stall rate.

## Per-route scoring

Backends identical on `/cheap` (5ms), different on `/expensive` (50ms vs 200ms). 16 workers each,
60 clients, hedging off, mean of 3 runs:

| | One EWMA per backend | Per (backend, route) |
|---|---|---|
| throughput | 1,439 req/s | **1,740 req/s** |
| `/cheap` p50 / p99 | 24 / 113ms | **11 / 49ms** |
| `/expensive` p50 / p99 | **74** / 307ms | 106 / **210ms** |
| traffic split b1/b2 | 76% / 24% | 24% / 76% |

## Edge cases

| Case | How snix handles it |
|---|---|
| A dead backend refuses in microseconds, faster than any healthy reply | The first **success** wins a race, not the first result |
| Hedging into a suspect backend | Hedge targets must be `Stable()`: not on probation, not dead |
| A request sent before a backend died, succeeding after | Ignored: only the active probe can bring a dead backend back, so a late success can't skip the cooldown |
| Testing a dead backend | snix's own probe, never a client's request. Using a client request as the test cost ~9 × 502/min against a frozen backend (each waited the 5s timeout) |
| Retrying the proxy's own 503s | Never retried |
| A backend that freezes with its socket open | A primary beaten by a hedge counts as a health failure |
| A healthy backend that stalls 5% of the time | Needs 3 lost races *in a row* to reach probation (~1 in 8,000) |
| A backend that's steadily slow | Never hedged: the 4× threshold is against its own normal |
| A backend that suddenly gets slower | Short probation at most, until its normal catches up |
| A backend coming back from dead | Cold start: limit at the floor, latency data cleared |
| Whole pool slow | The concurrency limit blocks hedges before the 5% budget is needed |
| Time spent queueing | Comes out of the request timeout, never added to it |

## Observability

snix serves Prometheus metrics on a separate admin port (`-admin :8091`), so a scrape never goes
through admission control and can't be shed under overload. `make monitor-up` (in `docker/`)
starts Prometheus on `:9090` and Grafana on `:3000` with the `snix` dashboard provisioned. It
runs as its own compose project, so pool restarts don't wipe the graph history.

| Panel | Question it answers |
|---|---|
| Client vs backend latency | Is p99 rising, and is it the backends or snix's own queue? The gap between the lines is queue time. |
| Requests by outcome | Am I failing, or choosing to refuse work? Sheds are split out from other 503s. |
| Limit vs in-flight | Is the adaptive limit tracking each backend's capacity? In-flight must fall to 0 when load stops. |
| Gradient, queue depth | Is the controller seeing queueing, and is the shared queue absorbing it? |
| Health state | Who is in probation, dead or half-open, and for how long? |
| Hedge / retry rate vs budget | Is speculative work under its 5% / 10% ceilings? |
| Expected latency | The per-(backend, route) number `Score` ranks on. |

Two things to know when reading it:
- The route label only takes values from `-metric-routes` (default `/cheap,/expensive`); any other
  path is labelled `other`. Raw paths would be unbounded cardinality.
- A histogram p99 is an estimate interpolated inside a bucket. Benchmark numbers in this README
  come from loadgen, which keeps every sample.

## Running in a container

`cd docker && make proxy-image` builds `snix-proxy:dev`. It's distroless static, about 20MB,
runs as non-root, and exposes 8090 (traffic) and 8091 (admin).

The admin port serves the two probes a supervisor polls:

| Endpoint | Answers | Deliberately does *not* check |
|---|---|---|
| `/healthz` (liveness) | "Is the process able to answer?" | Backends. If it did, a backend outage would make Kubernetes restart every snix pod at once. |
| `/readyz` (readiness) | "Send traffic here?" 200, or 503 once draining | Backends. With none healthy, a fast honest 503 beats every snix pod being pulled from rotation. |

On SIGTERM (or Ctrl-C), snix shuts down without dropping requests:

1. `/readyz` fails, and keep-alives are switched off, so clients on pinned connections reconnect
   elsewhere.
2. It keeps serving for `-shutdown-delay` (5s). Load balancers notice the failing probe only
   after a delay, and in Kubernetes endpoint removal runs alongside SIGTERM, not before it.
3. It stops accepting and drains in-flight requests for up to `-drain-timeout` (10s).
4. The admin port closes last, so `/readyz` and `/metrics` answer through the whole drain.

Delay + drain must fit inside the supervisor's grace period. Kubernetes allows 30s by default,
but `docker stop` allows only 10s, so use `docker stop -t 30`. A second signal exits immediately.

## Finding backends by DNS

`-backends` is a fixed list, read once at startup. That breaks wherever backends come and go:
a restarted pod comes back on a new IP, and new replicas are never seen. `-discover name:port`
replaces the list with a DNS name that is re-resolved every `-discover-interval` (5s). It works
with any name that resolves to one address per instance: a Kubernetes headless Service, or a
scaled Docker Compose service. snix needs no Kubernetes API access, only a resolver.

Each poll compares the answer with the pool:

| DNS says | snix does |
|---|---|
| a new address | Adds it as a cold start. The adaptive limit begins at its floor, so a new backend ramps up instead of being flooded. |
| an address is gone | Drains it: no new requests, in-flight ones finish. Its state (latency, limit, health, metric series) is deleted once nothing is in flight, never in the same poll. |
| a gone address is back while still draining | Puts it back in rotation with its state kept, because it's the same process. |
| an error, or no addresses | Nothing. A DNS hiccup must not empty the pool. |

A backend is identified by `ip:port`, so a replacement pod is a new backend with no inherited
history. Being listed by DNS gets a backend into the pool; snix's own health check still decides
whether it gets traffic.

Try it: `cd docker && make disc-up`, then `make disc-scale N=6` while the loadgen runs
(`docker/discovery.yml`; snix runs in the compose network because Docker's DNS only answers
there).

| Under 400 req/s | Errors | p99 |
|---|---|---|
| Scale 3 → 6 | 0 | 54ms |
| Scale 6 → 3 | 13 × 502 (of 11,956), max 4s | 55ms |

Scale-down errors come from a race that discovery can't close. A stopped backend refuses
connections at once, and snix only notices at its next poll; passive health checks and retries
cover the gap. The fix is on the backend's side: keep serving briefly after SIGTERM
(`backends -shutdown-delay`, a preStop sleep in Kubernetes). **Under Docker even that doesn't
help:** Docker's DNS keeps listing a stopping container until it exits, while Kubernetes drops a
pod as soon as termination starts. On Kubernetes the delay works:

| Scale 6 → 3 on Kubernetes, 400 req/s, 3 runs each | 502s per run (of ~14,000) | Slowest request |
|---|---|---|
| Backend exits at once on SIGTERM | 32, 22, 8 | 2.05s |
| Backend serves 6s more | 0, 0, 0 | 74ms |

The delay has to be longer than `-discover-interval`, because snix may have polled just before the
pod started terminating.

A rolling update needs one more setting. Left alone it replaces every pod in about 3s, so snix can
find its whole pool swapped for cold backends in a single poll:

| Rolling update at 400 req/s, 3 runs each | 502s per run | 503s per run |
|---|---|---|
| Backend exits at once | 42, 38, 36 | 950, 17, 355 |
| Serves 6s more | 0, 0, 0 | 0, 10, 0 |
| Serves 6s more, `minReadySeconds: 10` | 0, 0, 0 | 0, 0, 0 |

With `minReadySeconds` only one backend is cold at a time. The rollout takes about 33s.

## Running on Kubernetes

![snix on Kubernetes: the request path, what snix learns, and monitoring](docs/architecture.png)

(Editable source: `docs/architecture.drawio`.)

`k8s/` runs the whole system on a one-node [kind](https://kind.sigs.k8s.io) cluster. It needs
`kind` and `kubectl`; the images are built locally and copied in, so there is no registry.

```
cd k8s
make up           # cluster, images, 3 backends + 1 snix
make monitoring   # Prometheus on :9090, Grafana on :3000
make down         # delete everything
```

snix answers on `localhost:8090`, so the loadgen works unchanged. The Docker monitoring stack and
the discovery harness use the same host ports, so stop them first.

- snix finds its backends through a **headless Service**, so it balances each request itself
  instead of leaving it to kube-proxy.
- Prometheus finds **every snix pod** through the Kubernetes API rather than scraping the snix
  Service, which would hit a random replica each time. Each series carries a `replica` label.
- Grafana uses the same dashboard file as the Docker setup (`docker/monitoring/grafana`).
- The pods run on one laptop, so this tests pod churn, not a machine dying.

### snix vs kube-proxy

The same 4 backend pods, reached through an ordinary ClusterIP Service or through snix, with one
pod's CPU cut while it runs. 300 req/s from inside the cluster, 3 runs each, alternating:

| Slow pod's CPU | kube-proxy p99, per run | snix p99, per run | Traffic to the slow pod (kube-proxy / snix) |
|---|---|---|---|
| 1 CPU (none slow) | 54, 55, 55ms | 55, 55, 55ms | no pod is slow |
| 200m | 126, 55, 182ms | 56, 56, 57ms | 21, 8, 20% / 6, 4, 5% |
| 150m | 195, 128, 267ms | 56, 57, 58ms | 16, 14, 18% / 5, 4, 4% |

- With nothing wrong, snix adds about 1ms to p50 and nothing measurable to p99.
- kube-proxy picks a pod at random when a connection opens, so its result depends on luck: in one
  200m run few connections landed on the slow pod and it matched snix.
- The first 10s of each run are discarded, so these are steady-state numbers, not how fast snix
  reacts. Every request in every run got a 200 either way; the difference is latency only.

Repeat it: `cd k8s && make e3 CPU=150m RUNS=3`.

### Several snix replicas

Replicas share nothing: each has its own latency estimates, limits, queue, budgets and health view.
3 runs each (`k8s/e4.py`), middle value shown.

**Do their limits add up?** 2,000 req/s against 3 backends, about 1.5x what they can serve:

| snix replicas | 2xx/s | p99 | Limit per backend, all replicas summed | Peak requests at one backend |
|---|---|---|---|---|
| 1 | 1,296 | 249ms | 6.6 | 8 |
| 2 | 1,334 | 250ms | 7.3 | 8 |
| 4 | 1,403 | 250ms | 8.5 | 10 |

- Barely: 4 replicas allowed 1.3x what one does, not 4x. Each sees the queueing the others cause
  and lowers its own limit.
- That stops at the floor. `-limit-min` is 2 per replica, so 4 replicas cannot go below 8 per
  backend, and 8.5 is nearly there. By that arithmetic 10 replicas would force at least 20 (not
  tested). Lower `-limit-min` before running many replicas over small backends.
- At 300 req/s, p99 was 55-56ms at every replica count.

**Do they disagree?** 300 req/s for 60s, with a 4th backend answering 503 half the time:

| snix replicas | 503s sent to clients, per run (of ~18,000) | Time the replicas disagreed on whether it was dead |
|---|---|---|
| 1 | 66, 23, 52 | n/a |
| 2 | 88, 103, 49 | 56, 51, 36% |
| 4 | 150, 116, 152 | 96, 90, 100% |

- Every replica has to learn that the backend is bad from its own traffic, so 4 replicas passed on
  about 3x the errors of one. (snix relays a backend's 503 by design instead of retrying it.)
- This is close to a worst case. The backend passes half its recovery probes, so it keeps coming
  back, and it has no readiness probe. With one, Kubernetes can remove a bad pod for all replicas.

Repeat it: `cd k8s && make e4 PART=limits` (about 18 minutes) or `PART=health` (about 13).

## Running it

```sh
cd docker && make build && make up        # five backends, waits for healthy
cd .. && go run ./proxy -backends "$(cd docker && make -s pool)" -limit adaptive

go run ./loadgen -url http://localhost:8090 -routes "/cheap=80,/expensive=20" \
  -rate 900 -settle 15s -d 60s
```

Dashboards: `cd docker && make monitor-up`, then open http://localhost:3000.

Smoke test, the same one CI runs: `./scripts/smoke.sh`. It runs 3 native backends and 10s of
light load, and fails on any unanswered or non-2xx request. It deliberately has no latency
thresholds.

Faults (target `b5` by default): `make pause`, `make kill`, `make recover`,
`make throttle CPUS=0.15`, `make throttle-all CPUS=0.3`, then `make reset`. The full runbook
and harness gotchas are in [`docker/README.md`](docker/README.md).

Check the load generator's `no-response` count before believing anything else: a nonzero value
usually means the proxy died. Stop a background proxy with SIGTERM, not SIGINT, which a
non-interactive shell ignores for background jobs.
