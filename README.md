# Reverse Proxy — Design

## Overview

*(what the proxy does, rough numbers — TODO)*

## Component diagram



```mermaid
---
config:
  layout: elk
---
flowchart TB
 subgraph PROC["Reverse proxy process"]
        MAIN["Main Listener<br>blocks: accept()"]
        INFO["Backend Info"]
        CHECK["Inferred Backend Check"]
        HANDLER["Proxy Handler"]
        REGISTRY[("Backend Registry<br>guard: mu_")]
  end
    REQUEST(["Request"]) --> MAIN
    MAIN <-- decision --> HANDLER
    INFO -- load --> HANDLER
    CHECK -- health --> HANDLER
    INFO -- latency --> CHECK
    INFO <-- state --> REGISTRY
    MAIN -- forward --> B1(["Backend 1"]) & B2(["Backend 2"]) & BN(["Backend N"])

     MAIN:::process
     INFO:::process
     CHECK:::process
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

*Only one of the three `forward` edges fires per request — the one `decision` picked. `guard: mu_` is a placeholder name, not yet decided in code.*

**Open question the diagram surfaces:** Proxy Handler never reads Backend Registry directly —
only through Backend Info. Inferred Backend Check's health state feeds Handler live but never
writes back into Registry. Worth settling explicitly below: is Backend Info the single mediator
for every registry read, and should probation state persist into Registry too, or stay
transient?

## What I expect to break first

*(TODO)*

## Failure modes

*(TODO — backend dies mid-request, slow backend, all backends down, retry storm)*

## Decisions (4–5, each with a rejected alternative)

*(TODO — one is already effectively decided by the diagram: LB signal is backend-reported load
(Backend Info) + passive health (Inferred Backend Check), rejected alternative: proxy-inferred
latency alone, à la Netflix Ribbon's `WeightedResponseTimeRule`. Write it up properly here.)*
