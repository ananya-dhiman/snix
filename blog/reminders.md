# snix blog — outline and reminder sheet

This is scaffolding, not the post. The post goes in `draft.md`, in my own words. Each section
below has **prompts** (questions the section should answer) and **don't forget** (facts, dates
and numbers pulled from the repo so the two months don't have to be remembered).

Sources the reminders were pulled from: `roadmap-active.md` (the proxy build log),
`notes/Network/proxy.md`, `network/snix/README.md`, git history of `network/snix/`.

---

## Format: one rule per section

Tell it in **build order**, with each step following the same small loop, because that loop is
the actual story of the project:

> **what I had → what hurt (a number) → what I built → what I rejected and why → what the
> benchmark said → what broke that I didn't expect**

Not every section needs all six. But a section with no number and no rejected alternative is
probably a section that can be cut.

House style to keep: `❌ wrong idea / ✅ correct idea` for the misconceptions, one Mermaid
diagram per question, every number with its scenario stated next to it.

---

## Proposed skeleton

### 0. Title + one-paragraph hook
**Prompts**
- What is snix in one sentence? (adaptive reverse proxy in Go: routes each request to the
  fastest healthy backend *for that route*)
- What is the one headline result? Pick one, not four.

**Don't forget**
- Candidate headline numbers (same scenario, so they compare): round robin p99 **182ms** →
  score-based **78ms**, max **1.32s → 105ms**, throughput **358.8 → 1,608.3 req/s**.
- Hedging: p99 **413ms → ~64–78ms** for **~4.5–4.6%** extra backend load (see "numbers to
  reconcile" below — pick one figure).

### 1. Why build a proxy at all
**Prompts**
- Why this after the broker? What does a proxy teach that the broker and RedDB didn't?
- Forward vs reverse proxy, one line each.
- What was the "angle" going in?

**Don't forget**
- The roadmap's reason: load balancing, failure detection, retries + idempotency, timeouts,
  backpressure between *two* connections — all new ground the broker didn't cover.
- The original angle was **backend-reported load** (ORCA / HAProxy `agent-check`) vs
  proxy-inferred signals. It ended up **proxy-inferred only** — that's a section 9 item.
- Reading done before writing code (22–30 Sep): Beej, HPBN ch. 2–4, Envoy "Life of a Request",
  SRE book cascading failures, Brooker's backoff + jitter.

### 2. The design constraint: only signals the proxy can see
**Prompts**
- Why "no backend changes"? What does that rule out?
- Which signals do real proxies use, and what's the false-positive risk of each?

**Don't forget**
- The signals table already in `notes/Network/proxy.md` (TTFB, TTLB, peak EWMA, outstanding,
  consecutive 5xx, success-rate-vs-peers) with who uses each (nginx, Linkerd, Envoy). Good
  candidate to reuse almost as-is.
- Peak EWMA in one line: jumps up on a slow response, drains slowly; decay rate is the knob.

### 3. Step 1 — skeleton + round robin baseline (2–6 Oct)
**Prompts**
- Why `net/http` Transport instead of hand-rolled dialing/pooling?
- Why a plain `http.Handler` instead of `httputil.ReverseProxy`?
- Why build fake backends instead of mocks, and what failure shapes do they simulate?
- What did round robin do with a degraded backend?

**Don't forget**
- Registry = `map[string]*Backend` + `sync.RWMutex`; `Get`/`All` return **copies** so a reader
  can't see a field change after the lock drops.
- Plain handler so each failure is one explicit `if`: 503 no healthy backend, 502 on
  `RoundTrip` error.
- `:8090` not `:8080` (Docker collision) — tiny, but a nice honest detail.
- Backends: steady jitter, probabilistic spikes (GC pause / cache miss), step degradation
  after N seconds (leak / noisy neighbour), error rate.
- Baseline 6 Oct: 2,683 vs 2,699 requests split — **even split despite one backend 5–10x
  slower**. p50 looks fine (26ms), the tail doesn't (p99 182ms, max 1.32s).
- Percentiles are nearest-rank, not interpolated.

### 4. Step 2 — score-based routing (11 Oct)
**Prompts**
- What's the formula and what does each half do?
- Why per (backend, route) instead of one number per backend?
- What happens on cold start?

**Don't forget**
- `Score = peak-EWMA latency × (outstanding + 1)`.
- Per-route benchmark (realistic backends, `-workers 16`, 80% `/cheap` / 20% `/expensive`):
  one EWMA per backend 1,439 req/s, `/cheap` p50 24ms → per-route **1,740 req/s, 11ms**.
- **Honest trade-off:** `/expensive` p50 got *worse* (74 → 106ms) because per-route piles
  expensive work on the backend that's best at it. p99 still better (307 → 210ms).
- Why `-workers 16` matters: without a worker bound, misrouting costs nothing measurable.
- "**Measure per route, limit per backend**" — a route isn't a resource, it has no workers.
  (Belongs here or in section 8; it's one of the best lines in the notes.)
- Mechanism note: closed-loop loadgen means part of the throughput gain is freed workers, not
  faster backends.

### 5. Step 3 — health checking / probation (16 Oct)
**Prompts**
- Why error-triggered and not latency-triggered?
- Walk the state machine.
- Why no separate health-check ticker?

**Don't forget**
- 3 consecutive failures → probation; next 20 requests are the trial; <80% success → dead;
  dead → half-open after 10s cooldown; that one real request *is* the probe.
- "Probation measures, it doesn't protect" — Score doesn't punish errors, so the backend
  keeps its traffic share during the trial. Exclusion only starts at dead.
- Benchmark: backend-2 at `-error-rate 1.0` → 27,112 ok, 61 503s.
- Accepted gap: half-open is "about one probe", not exactly one (`Healthy()` has no side effect).

### 6. Step 4 — hedged requests + token budget (13 Nov)
**Prompts**
- What problem can ranking structurally *not* solve?
- How was the threshold chosen?
- Why hedging and not tied requests? Why a budget?
- When is a request safe to hedge?

**Don't forget**
- **The first experiment was the wrong one**: stalls on only one backend → Score had already
  moved 99.3% of traffic away → only ~20 of 25,000 requests ever stalled → hedging looked
  useless. Hedging only pays when the backend you'd *correctly* pick stalls.
- Threshold sweep: 2x = 1,059 false hedges, −9% throughput, p99 tripled. 4x = lowest that
  fires at the real stall rate. "Measured, not reasoned."
- **p95 was unreportable** (28 / 408 / 409ms across identical runs) because the stall rate was
  exactly 5%. "A percentile that sits on the fault rate measures luck, not the system."
  Probably the single most interesting finding in the project.
- Budget: +0.05 token per request, 1 token per hedge → caps hedging at ~5%, stops hedging
  when the whole pool is slow (correlated slowness).
- Hedging vs tied requests: tied pays 2x on every request.
- Loser is `Abandon`ed, never `Record`/`Fail`/`Observe` — losing a race isn't a failure.
- Each attempt gets its own child context; one shared ctx would kill the winner mid-`io.Copy`.
- `DecideFallback` refuses when half the pool or more is unhealthy.
- `Stale()` blocks hedging until a cell has fresh samples → that's why `max` barely moves.
- GET only *and* no body (`r.Clone` shares the body, so a GET-with-body hedge reads a drained
  reader).

### 7. The bugs (could be its own section, or spread through 3–6)
Recommendation: **give it its own section.** It's the part readers remember. Group them by the
lesson, not by date.

**Don't forget — "a fast failure looks like a fast backend" family**
- 12 Oct: `Record` called on errors → connection-refused in ~1ms → dead backend scored as the
  *fastest*. Fix: `Fail` path that doesn't touch latency.
- 16 Oct: 502/503/504 have `err == nil` → invisible to health check. A backend failing every
  request would never trip probation.
- 24 Nov: hedge `select` took the first *result*, not first *success* → a microsecond refusal
  beat a healthy primary, and the good answer was thrown away. Hedging made things worse than
  not hedging.

**"Cold start / no data" family**
- 16 Oct: score `0` meant both "never tried" and "tried, never succeeded" → always-failing
  backend unbeatable. Fix: `attempts` counter, `+Inf` for tried-never-succeeded.
- 13 Nov: that fix over-corrected — at startup every backend has attempts in flight and no
  samples → all `+Inf` → **339 instant 503s in the first 10ms**. Hidden by a single warm-up
  request. Fix: only *completed* attempts count.
- 24 Nov: `+Inf` was a **life sentence** (no traffic → no samples → stays `+Inf`). Fix:
  `coldProbeInterval` 10s.

**"Measurement lies" family**
- `MaxIdleConnsPerHost` at Go default 2 → TCP connect time measured as backend latency.
  Fixed because the measurement was wrong, not because it was slow.
- Latency in whole milliseconds → sub-ms samples became 0 → `0 × (outstanding+1)` wiped out
  the in-flight term → map order picked the backend. After fix: 101,623 / 19,324 split
  between a 0.5ms and 2ms backend.
- Closed-loop loadgen / coordinated omission (see section 8).

**"Proxy correctness" family**
- Hop-by-hop headers forwarded (RFC 7230 §6.1) → backend's `Connection: close` killed the
  client's keep-alive.
- Hedges targeting probation / half-open backends → `Stable()` vs `Healthy()`. A lost hedge
  stole the half-open probe without producing a verdict.
- Budget checked before `DecideFallback` → tokens spent on hedges never sent.

**How they were found:** benchmarks found some, testing found some, a **cold code review on
24 Nov found seven**. Worth saying honestly which was which.

### 8. Step 5 — backpressure / adaptive concurrency limit (28 Nov → in progress)
**Fill in when v1 finishes.** What's already decided and worth keeping:

**Don't forget**
- The problem: proxy accepted unbounded work and parked it in the backend's accept queue,
  where it can't be seen, timed out, or reported honestly.
- **Open-loop loadgen had to come first** — closed-loop can never push past capacity, so
  admission control is unmeasurable with it. Poisson arrivals, latency timed from *scheduled*
  arrival (coordinated omission), goodput vs throughput.
- Five decisions + rejected alternatives (all in the roadmap, 28 Nov):
  per-backend cap + one shared queue (❌ HAProxy per-server queue) · a queue at all
  (❌ reject-only) · queue deadline carved out of request timeout (❌ additive) · gradient
  adaptive limit (❌ fixed `maxconn`, ❌ AIMD) · latency → capacity, errors → health
  (❌ multiplicative cut on failure).
- Three hazards: peak EWMA is the wrong input for a controller · `rtt_noload` must expire
  (windowed min, use the *completed* window) · don't grow a limit you're not exercising.
- "Two loops, one signal — braking with two feet." Separated by timescale, not strength.
- Hedges use `TryAcquire` (never queue) — a hedge that queues is the feedback loop the budget
  exists to stop.
- No `Retry-After` header on shed responses, on purpose.
- Three error types: `ErrNoHealthy` / `ErrAllInf` / `ErrAllFull` — only the last one queues.
- Headline experiment planned: degrade mid-run; unlimited vs best fixed vs adaptive.
- *To fill:* fixed sweep results, the goodput knee, adaptive vs tuned numbers.

### 9. What I left out, and why (the honest section)
**Don't forget**
- **Backend-reported load** — the original angle. Never built; `registry.UpdateLoad` is still
  a stub. Say why it slipped.
- **OTel** — dropped 28 Nov: plumbing, teaches nothing the project was for, no benchmark.
- **Retry with backoff + jitter** — rejected for a pool: backoff lets the *failed* thing
  recover, but the proxy retries a *different* backend. (Retry itself: built or not by v1? —
  update.)
- **Scatter-gather** — wrong layer; a proxy works *because* the request is opaque to it.
  Good ❌/✅ material already written in `proxy.md`.
- Tied requests, rate limiting, TLS, HTTP/2, hot reload, LLM routing, ML scoring.
- **Known gaps still in the code:** `route` is the raw path (unbounded map), backends
  hardcoded in `main.go`, half-open ≈ one probe, race detector not run since `admit` landed,
  round robin removed so the baseline can't be reproduced.
- **Benchmark limits:** loopback only, 2 backends, 3 runs per arm (no error bars on
  throughput), closed-loop for every result before 28 Nov.

### 10. What I'd tell myself at the start
**Prompts** — 3–5 lessons, each one sentence. Candidates from the notes:
- Measure the threshold, don't reason it.
- Design the experiment so the feature *can* win, or you learn nothing.
- Every "fast" signal needs to ask: fast success or fast failure?
- A cold review finds what your own testing can't.
- Read the accessible piece first, the primary source second (the Envoy / Tail at Scale
  "didn't understand anything" story — optional, but it's true and relatable).

### 11. Reading list
Pick 4–6 that actually changed a decision, with one line on *which* decision. Candidates:
Envoy life of a request, SRE book cascading failures, Brooker on backoff + jitter, Tail at
Scale, AWS load shedding, Netflix adaptive concurrency limits, Fail at Scale.

---

## Diagrams needed (house style, one question each)

| # | Question it answers | Type | State today |
|---|---|---|---|
| D1 | What are the components and what guards shared state? | `flowchart LR` | **Stale** in both `proxy.md` and README — missing `healthcheck`, `budget`, `admit`, `limit`; "Inferred Backend Check" name doesn't match code; guards not named per structure |
| D2 | Life of one request (admit → decide → attempt → settle) | `sequenceDiagram` | `proxy.md` has the pre-hedging one only |
| D3 | The hedge race | `sequenceDiagram` | Doesn't exist |
| D4 | Health states of one backend | `stateDiagram-v2` | Doesn't exist (healthy → probation → dead → half-open) |
| D5 | Admission queue: full pool → wait → re-decide → 503 | `flowchart` or `sequenceDiagram` | ASCII in `proxy.md` — convert |
| D6 | Build timeline | Mermaid `timeline` or a table | Doesn't exist; a table may be enough |
| — | Scatter-gather (future scope) | `flowchart LR` | Fine as is, optional in the blog |

D3 and D4 can be drawn now (that code is stable). D1, D2, D5 wait for `admit`/`limit` to land.

---

## Numbers to reconcile before publishing

These disagree between the roadmap and the README — pick one source of truth:
- Hedging p99 "on": **64ms** (roadmap) vs **78ms** (README table, mean of 3) vs **63ms** (README
  intro line).
- Hedging throughput: 637 → 1,340 (roadmap) vs 645 → 1,257 (README).
- Hedge cost: 4.5% vs 4.6%.
- README says "Health gate = success rate vs peers" — the code does consecutive-error
  probation, not peer comparison. Fix the README.
- The probation benchmark (61 503s) was to be re-run after the cold-start fix — was it?
- Round robin baseline is from before realistic backends and before the bug fixes. Restore RR
  behind a flag and re-run, or label it historical.

---

## Before publishing
- [ ] Every number has its scenario next to it (backends, concurrency, duration, open/closed loop)
- [ ] Re-run every headline benchmark on the final v1 binary
- [ ] `go build -race` + a loadgen run, clean
- [ ] Mermaid diagrams validated/rendered
- [ ] Code snippets ≤ 15 lines each, only where the code *is* the point (the `select`, the
      score formula, `Acquire`'s loop)
