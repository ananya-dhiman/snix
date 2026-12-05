# Fault harness

Five backends in containers. The proxy under test runs **natively on the host** — containers
exist to control the backends' *environment*, not to package Snix. That split keeps race builds,
pprof and log reading trivial, and means the proxy needs no container-IP discovery: it talks to
published ports on localhost.

```sh
cd docker
make build           # once
make up              # start all five, wait for healthy
make pool            # prints the -backends flag

cd ..
go run ./proxy -backends "$(cd docker && make pool)" -limit adaptive
```

Then a fault target, then `make reset`. `make help` lists everything.

## The pool

Five **identical** containers, `snix-b1` … `snix-b5`, on ports 9001–9005, 1.0 cpu each.

Identical on purpose. A real pool is one deployment whose members diverge because of their
*environment* — a noisy neighbour, a throttled host, a frozen process — not because somebody
configured them differently. That is exactly the situation a proxy has to infer capacity from,
and it means any limit divergence Snix reports was caused by the injected fault rather than by
the harness having been told the answer in advance.

`b5` is the default fault target, so `b1`–`b4` stay as a healthy control group.

## Two things that are load-bearing, not detail

**`-cpu-frac=0.2`.** Each request spends a fifth of its time on real CPU work and the rest
sleeping. Both extremes are traps, and both were measured:

- **All sleep** (the flag's default) makes a container CPU limit *invisible*. Sleeping parks the
  goroutine and consumes no CPU, so cutting a container from 1.0 to 0.1 cpus left median latency
  at 6ms against an unthrottled 5ms. Every throttle experiment below would have measured nothing
  — and would have cheerfully reported that an adaptive concurrency limit tracks capacity changes
  it had never once been shown.
- **All CPU** is the opposite trap. One core then serves one request at a time, so the correct
  concurrency limit is ~1, which is the controller's own floor — and a controller that works
  looks identical to one that has given up.

A fifth keeps capacity high enough that the right limit sits comfortably above the floor (4–7 in
practice) while still scaling with the container's CPU share.

**Capacity is ~1,400 req/s** for the five-backend pool on an 80/20 `/cheap`+`/expensive` mix, and
CPU-bound work makes that far lower than the old sleep-only harness managed. Numbers here are
**not comparable** to the pre-Docker benchmarks, which ran at 2,000–2,500 req/s. Drive 600–1,400
req/s to exercise the limits; below ~400 every limit correctly sits on its floor because the
growth gate refuses to raise a limit nothing is exercising.

Allow **10–20s of `-settle`** before measuring. The adaptive limit starts at its floor and climbs,
so a short run measures the ramp rather than the result.

## The experiments

### 1. Black hole — `make pause`

Freezes the process via the freezer cgroup: **the socket stays open and nothing is refused**, so
the proxy's only symptom is silence. Verified distinct from `kill`: `pause` makes curl time out
(exit 28), `kill` refuses in 0.16ms (exit 7). This is the one fault that cannot be simulated with
an application flag, because the app has to stop answering *without* closing the connection.

Exercises `requestTimeout`, probation, hedging, and the concurrency limit under a real fault.

Predictions:
- A paused backend holds every slot it is given for the **full 5s** `requestTimeout`. Unlimited,
  that is unbounded damage; with a limit it is capped at L slots. **The limit should contain a
  black hole automatically** — a protection we have never tested.
- Its `rtt` explodes, so the gradient should collapse and quarantine it at the floor.
- `Stale()` blocks hedging after 30s without a fresh sample, so a black hole may become
  **un-hedgeable exactly when hedging would save you.** Still the bet for what breaks first.

### 2. Hard death and recovery — `make kill`, then `make recover`

Connections refused immediately: the fast-failure case retry exists for. Exercises retry,
probation → dead → cooldown → half-open, `coldProbeInterval`, and the limit re-growing from the
floor.

Predictions: retry hides the 502s (23 → 1 measured locally). Recovery is slow — a 10s cooldown
**plus** the limit ramp before the recovered backend carries its share.

### 3. One backend throttled — `make throttle TARGET=b5 CPUS=0.15`

A real cut to parallel capacity, and the experiment the whole adaptive limit exists for.

**Already validated:** at 900 req/s, throttling b5 mid-run dropped its gradient to 0.09 and its
limit to the floor while b1–b4 held at 4–7 with healthy gradients. Goodput stayed at 907/s with
zero shedding, because traffic moved to the healthy four. Per-backend capacity tracking, on real
infrastructure, with nothing told to the proxy.

### 4. Whole pool throttled — `make throttle-all CPUS=0.25`

Correlated slowness: nothing is comparatively better, so ranking has nowhere to send traffic.
Exercises the **hedge budget**, which exists precisely for this and has never been tested, plus
whether the limiter avoids a death spiral when every backend degrades together.

Prediction: the latency threshold trips on everything, the 5% budget is the only thing stopping
traffic doubling, and limits shrink pool-wide into shedding.

## Out of scope

Network-level faults (packet loss, added RTT) need `tc` with `NET_ADMIN` or a Toxiproxy sidecar.
The four cases above cover every failure *class* Snix handles; packet loss would re-test the same
code paths through a harder-to-run harness.

## Harness gotchas worth knowing

- **`make rebuild`, not `make build`, after editing `backends/`.** Docker 29 refuses to retag an
  existing image and fails *after* printing "Successfully built", so the pool keeps serving the
  previous binary and nothing says so. `rebuild` tears down first so the tag can be dropped.
- **The image is built once with plain `docker build`, not `compose build`.** All five services
  share one image; a `build:` stanza on each makes compose build it five times in parallel, and
  the copies race to apply the same tag.
- **Check `no-response` in the loadgen output before believing anything else.** A nonzero count
  usually means the proxy died, not that the test found something.
