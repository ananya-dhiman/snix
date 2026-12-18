<p align="center">
  <img src="snix-banner.svg" alt="snix" width="560">
</p>

<h3 align="center">An adaptive reverse proxy and load balancer in Go</h3>

snix sends each request to the backend that is fastest for that route right now. It learns each
backend's capacity from latency alone, so backends need no changes. Slow requests are hedged,
failed ones retried, dead backends taken out of rotation, and load the pool can't serve gets a
quick 503. It runs as a single binary, in Docker, or on Kubernetes, with Prometheus metrics and a
Grafana dashboard.

## Architecture

**Inside snix**

![Inside snix: data plane, shared state and control plane](docs/internals.png)

**On Kubernetes**

![snix on Kubernetes: request path, discovery, monitoring and CI](docs/architecture.png)

Editable sources: [`docs/internals.drawio`](docs/internals.drawio),
[`docs/architecture.drawio`](docs/architecture.drawio).

## Results

Everything ran on one laptop against simulated backends.

**Compared with a baseline**

| Scenario | Baseline | snix |
|---|---|---|
| Overload: 2,000 req/s on ~1,400 capacity | no limit: 163 req/s served, p99 4.94s | **1,375 req/s served, p99 252ms** |
| Random stalls: 5% of requests take 400ms | no hedging: 649 req/s, p99 413ms | **1,181 req/s, p99 124ms** (106-350ms over 3 runs), 4.3% extra load |
| Backends that differ by route | one latency per backend: 1,439 req/s | **1,740 req/s** (+21%) |
| One CPU-starved pod of 4, on Kubernetes | kube-proxy: p99 195ms | **p99 57ms** |

**Injected faults** (5 Docker backends, 900 req/s)

| Fault | What clients saw |
|---|---|
| One backend cut to 15% CPU | 907 req/s served, nothing shed |
| One backend killed, then restarted | 1 × 502 in 49,783 requests, p99 59ms |
| One backend frozen for 70s | 0 errors in 107,779 requests, p99 55ms |
| Every backend cut to 30% CPU | 642 req/s served, 28% shed, p99 251ms |

**Kubernetes**

| Scenario | Result |
|---|---|
| Scale down 6 → 3 at 400 req/s | 0 errors in 3 runs |
| Rolling update at 400 req/s | 0 errors in 78,038 requests |
| 1 → 4 snix replicas under overload | combined limit per backend rises only 1.3x (6.6 → 8.5), p99 unchanged |
| 1 → 4 snix replicas, one flaky backend | about 3x the errors, because each replica detects it alone |

The first two need the backend to keep serving for 6s after SIGTERM, and the rolling update also
needs `minReadySeconds: 10`. Both are set in [`k8s/backend.yaml`](k8s/backend.yaml).

## Results in Grafana

Dashed orange lines mark where a fault starts and ends.

**1. Overload.** 2,000 req/s on a pool that can serve about 1,400. Without a limit, p99 sits at the 5s
timeout and successful requests keep collapsing. With the adaptive limit, p99 stays near 250ms.

![p99 latency and successful requests, no limit then adaptive limit](docs/grafana/1-overload.png)

**2. Random stalls.** Hedging cuts p99 and stays under its 5% budget. The spikes are stalls that
went unhedged, because the budget was empty or a backend was on probation.

![p99 latency with hedging off then on, and the share of requests hedged](docs/grafana/2-stalls.png)

**3. One backend loses most of its CPU.** Traffic moves off b5 within seconds and returns once it
recovers. Client p99 doesn't move.

![Requests per second to each backend, and client p99](docs/grafana/3-throttle.png)

**4. One backend freezes.** b5 goes on probation (yellow), then dead (red). snix probes it (orange)
until it answers. Clients see no errors.

![Backend health states, and responses per second](docs/grafana/4-freeze.png)

**5. Rolling update on Kubernetes.** All three pods are replaced one at a time at 400 req/s, with no
errors.

![Backend pods joining and leaving the pool, and responses per second](docs/grafana/5-rollout.png)

Grafana estimates p99 from histogram buckets, so it reads a little higher than the tables, which use
exact values from the load generator.

## Edge cases

| Case | How snix handles it |
|---|---|
| A dead backend refuses in microseconds, faster than any healthy reply | The first **success** wins a race, not the first result |
| Hedging into a suspect backend | Hedge targets must be `Stable()`: not on probation, not dead |
| A request sent before a backend died, succeeding after | Ignored: only the active probe can bring a dead backend back, so a late success can't skip the cooldown |
| Testing a dead backend | snix's own probe, never a client's request. Using a client request as the test cost ~9 × 502/min against a frozen backend (each waited the 5s timeout) |
| Retrying the proxy's own 503s | Never retried |
| A backend that freezes with its socket open | A primary beaten by a hedge counts as a health failure |
| A healthy backend that stalls 5% of the time | Put on probation after 3 lost races in a row, but it passes the trial and isn't marked dead. With only two backends, hedging pauses during that trial |
| A backend that's steadily slow | Never hedged: the 4× threshold is against its own normal |
| A backend that suddenly gets slower | Short probation at most, until its normal catches up |
| A backend coming back from dead | Cold start: limit at the floor, latency data cleared |
| Whole pool slow | The concurrency limit blocks hedges before the 5% budget is needed |
| Time spent queueing | Comes out of the request timeout, never added to it |

## Running it

```sh
# Docker backends, snix on the host
cd docker && make build && make up
cd .. && go run ./proxy -backends "$(cd docker && make -s pool)" -limit adaptive
go run ./loadgen -url http://localhost:8090 -routes "/cheap=80,/expensive=20" -rate 900 -settle 15s -d 60s

# Kubernetes (needs kind and kubectl)
cd k8s && make up && make monitoring     # snix on :8090, Grafana on :3000
make e3 CPU=150m RUNS=3                  # snix vs kube-proxy
make e4 PART=limits                      # several snix replicas (or PART=health)
```

Faults, DNS discovery and monitoring under Docker: [`docker/README.md`](docker/README.md).
All flags: `go run ./proxy -h`.
