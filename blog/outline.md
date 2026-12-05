# snix blog — outline

**Shape of every section:** a real problem backends have → how snix handles it → why that
approach and not the obvious other one → one number that shows it worked.

Keep code to the few lines that *are* the idea. Facts and numbers are in `reminders.md`.

---

## 1. Intro
- What a reverse proxy is, in one line: it sits in front of your servers and decides which one
  gets each request.
- The usual way is round robin: take turns. It works fine as long as every server is healthy
  and equally fast.
- snix is an *adaptive* proxy. It watches how each backend is behaving and changes where
  requests go, using only what it can see from the outside. The backends don't have to change.
- Headline result in one line.

## 2. Problem: one backend gets slow
*Real case:* a memory leak or a noisy neighbour makes one server 5–10x slower. Round robin
keeps sending it half the traffic.
- **snix's answer:** score each backend by how fast it has been lately × how busy it is now,
  and send the request to the lowest score.
- **Why not plain average latency:** it reacts too slowly. *Peak EWMA* jumps up the moment a
  backend gets slow, then cools down gradually.
- **Number:** round robin p99 182ms → snix 78ms.
- *Snippet:* the score formula (one line).

## 3. Problem: some requests are just heavier
*Real case:* a search request costs 50x more than a health ping. A backend that happens to get
the heavy ones looks "slow" even when it isn't.
- **snix's answer:** track speed per backend *per route*, not one number per backend.
- **Why:** one number can only say "this backend is slower, so give it less of everything".
- **Honest trade-off:** heavy routes pile onto their best backend, so their median got worse.
- **Number:** 1,439 → 1,740 req/s; `/cheap` p50 24 → 11ms.

## 4. Problem: a backend stops working
*Real case:* a backend crashes, or starts answering every request with an error.
- **snix's answer:** a circuit breaker. After 3 failures in a row the backend goes on
  probation. If it fails the trial it's marked dead, and after a cooldown it gets one test
  request.
- **Interesting catch:** a dead server fails *instantly*, so at first it looked like the
  *fastest* backend. Being fast only counts if the request succeeded.
- **Why judge on errors and not slowness:** the score from section 2 already handles slow
  backends.
- *Diagram:* the health state machine.

## 5. Problem: random slow requests on healthy backends (p99)
*Real case:* a GC pause or a cache miss freezes a healthy server for 400ms. Nothing is
actually broken, so no ranking can avoid it. You only find out once you're already waiting.
- **snix's answer:** hedging. If a request takes 4x longer than normal, send a copy to the
  next-best backend and use whichever answers first.
- **Why 4x:** measured. At 2x it hedged on normal jitter and made p99 worse.
- **Why only GET:** a copy of a write (a payment, say) could happen twice.
- **Why not send every request twice** (tied requests): that doubles the load all the time.
  Hedging only pays on the slow tail.
- **Number:** p99 413ms → ~78ms for ~5% extra load.
- **Interesting catch:** the first experiment couldn't show hedging working at all, because the
  score had already moved traffic off the stalling backend.
- *Snippet:* the race (`select` on two attempts). *Diagram:* hedge sequence.

## 6. Problem: when everything is slow, hedging makes it worse
*Real case:* the whole pool slows down together. If every request sends a copy, you double the
load on servers that are already struggling. That's a retry storm.
- **snix's answer:** a token budget. Every request earns 0.05 of a token and each hedge costs
  1, so hedges can never be more than about 5% of traffic.
- **Why not backoff + jitter:** backoff gives the failing server time to recover, but snix
  sends the copy to a *different* server, so waiting only costs the user time.

## 7. Problem: more traffic than the backends can handle
*Real case:* a traffic spike. If the proxy accepts everything, requests queue up inside the
backends, latency keeps climbing and nobody gets a fast answer.
- **snix's answer:** cap the requests in flight per backend, with one short waiting line.
  Requests that have waited too long get turned away with a 503.
- **Why a line at all:** short bursts clear within milliseconds, so turning them away would
  waste work snix could have done.
- **Why an adaptive cap and not a fixed one:** a cap tuned on a healthy backend is wrong the
  moment that backend slows down.
- *To fill in when v1 lands:* the benchmark (no cap vs fixed cap vs adaptive cap).

## 8. What snix doesn't do (yet)
- Backends reporting their own load. This was the original idea and it was never built.
- Splitting one big request across servers. That's the wrong layer: the proxy shouldn't know
  what's inside a request.
- TLS, HTTP/2, observability (OTel), retries (unless they make v1).
- Benchmark limits: one machine, two backends, simulated faults.

## 9. What I learned
3–4 one-liners, for example:
- Measure the threshold, don't guess it.
- A fast failure looks like a fast server.
- Set up the experiment so the feature can actually win.

## 10. Further reading
3–5 links, each tied to the section it influenced.
