# Docker harness

Runs snix's backends in containers, so faults can be injected into their environment. Three
separate setups:

| Setup | Start | What runs |
|---|---|---|
| **Fault pool** | `make up` | 5 backends on ports 9001-9005; snix runs on the host |
| **Discovery** | `make disc-up` | snix and a scalable pool in containers, found by DNS |
| **Monitoring** | `make monitor-up` | Prometheus on :9090, Grafana on :3000 |

`make help` lists every target. The discovery and monitoring setups use the same host ports as the
kind cluster in `../k8s`, so don't run them together.

## Fault pool

```sh
cd docker
make build && make up
cd .. && go run ./proxy -backends "$(cd docker && make -s pool)" -limit adaptive
```

Five identical backends, `snix-b1` to `snix-b5`, 1 CPU each. They are identical so that any
difference snix reports comes from the fault. `b5` is the default target.

Measured at 900 req/s:

| Fault | Command | Result |
|---|---|---|
| Frozen: socket open, no answer | `make pause`, `make unpause` | dead in ~1s, 0 errors in 107,779 requests, back 1-8s after unpause |
| Killed: connections refused | `make kill`, `make recover` | dead in ~1s, 1 × 502 in 49,783 requests, limit back to normal ~15s after it returns |
| One backend slowed | `make throttle CPUS=0.15` | its limit drops to the floor, the other four take over, nothing shed |
| Whole pool slowed | `make throttle-all CPUS=0.3` | 642 req/s served, 28% shed, p99 251ms |

Run `make reset` after each one.

A dead backend gets no client traffic. After a 10s cooldown snix sends its own probe, and only a
successful probe brings the backend back.

## Discovery

```sh
make disc-up           # 3 backends, snix on :8090
make disc-scale N=6    # resize while traffic runs
make disc-logs         # watch backends being added and drained
make disc-down
```

Scaling down loses a few requests here (13 × 502 in 11,956), because Docker's DNS lists a container
until it exits. Kubernetes removes it when shutdown starts, so there it loses none.

## Before trusting a number

- **Load:** the pool serves about 1,400 req/s. Below about 400, every limit stays at its floor.
- **Settling:** use `-settle 10s` or more, because limits start at the floor and climb.
- **CPU work:** keep `-cpu-frac=0.2`. With no CPU work, throttling a container changes nothing.
- **`no-response` in loadgen's output:** if it isn't 0, check that snix is still running.
- **After editing `backends/`:** use `make rebuild`, not `make build`. Docker 29 can print
  "Successfully built" and still keep the old image.
- **Stopping a background snix:** use SIGTERM. Non-interactive shells ignore SIGINT for background
  jobs.
