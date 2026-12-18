#!/usr/bin/env python3
"""E4: what changes when snix runs as several replicas that share nothing?

  ./e4.py limits [runs]   300 and 2,000 req/s against 3 backends (~1,000/s of
                          capacity): do the replicas' limits add up past what
                          one snix would allow?
  ./e4.py health [runs]   300 req/s with a 4th backend answering 503 half the
                          time: do the replicas disagree about it, and what
                          does each of them learning it alone cost?

Every run restarts snix, so all replicas start cold and no run inherits the
last one's limits. Replica counts alternate within a run, so drift on the
machine hits all of them alike. Every replica's /metrics is read directly,
twice a second; Prometheus' 5s scrape would miss most disagreements.
"""
import collections, concurrent.futures, json, re, statistics, subprocess, sys
import threading, time, urllib.request

K = ["kubectl", "--context", "kind-snix", "-n", "snix"]
PORT = 8099
API = f"http://127.0.0.1:{PORT}/api/v1/namespaces/snix/pods"
COUNTS = (1, 2, 4)
FLAKY = {
    "apiVersion": "v1", "kind": "Pod",
    "metadata": {"name": "backend-flaky", "labels": {"app": "backend"}},
    "spec": {"containers": [{
        "name": "backend", "image": "snix-backend:dev", "imagePullPolicy": "Never",
        # No readiness probe on purpose: Kubernetes would notice the 503s and
        # pull the pod for every replica at once, which hides the question.
        "args": ["-name=flaky", "-port=8080", "-route-cost=/cheap=5,/expensive=50",
                 "-jitter-ms=3", "-workers=32", "-cpu-frac=0.2", "-error-rate=0.5"],
        "resources": {"requests": {"cpu": "250m", "memory": "32Mi"},
                      "limits": {"cpu": "1", "memory": "128Mi"}}}]}}


def k(*args, check=True, **kw):
    r = subprocess.run(K + list(args), capture_output=True, text=True, **kw)
    if check and r.returncode:
        sys.exit(f"kubectl {' '.join(args)}: {r.stderr.strip()}")
    return r.stdout


def pods(app):
    items = json.loads(k("get", "pods", "-l", f"app={app}", "-o", "json"))["items"]
    return [p for p in items if not p["metadata"].get("deletionTimestamp")], len(items)


def restart_snix(n):
    k("scale", "deployment/snix", f"--replicas={n}")
    k("rollout", "restart", "deployment/snix")
    k("rollout", "status", "deployment/snix", "--timeout=120s")
    while True:  # rollout status returns while old pods are still draining
        live, total = pods("snix")
        if len(live) == total == n:
            return [p["metadata"]["name"] for p in live]
        time.sleep(1)


LINE = re.compile(r'^(snix_\w+?)(?:\{(.*)\})? (\S+)$')


def scrape(pod):
    with urllib.request.urlopen(f"{API}/{pod}:8091/proxy/metrics", timeout=2) as r:
        out = {}
        for line in r.read().decode().splitlines():
            if "_bucket" in line:
                continue
            if m := LINE.match(line):
                labels = dict(re.findall(r'(\w+)="([^"]*)"', m[2] or ""))
                out[(m[1], tuple(sorted(labels.items())))] = float(m[3])
        return out


def total(sample, name, **want):
    return sum(v for (n, ls), v in sample.items()
               if n == name and all(dict(ls).get(a) == b for a, b in want.items()))


def drive(replicas, rate, secs):
    """One loadgen run; returns its report and the samples from the measured window."""
    started = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    samples, stop = [], threading.Event()

    def sampler():
        with concurrent.futures.ThreadPoolExecutor(len(replicas)) as ex:
            while not stop.is_set():
                t = time.time()
                try:
                    samples.append((t, list(ex.map(scrape, replicas))))
                except OSError as e:
                    print(f"  (missed a sample: {e})")
                stop.wait(max(0, 0.5 - (time.time() - t)))

    k("run", "loadgen", "--image=snix-loadgen:dev", "--image-pull-policy=Never",
      "--restart=Never", "--", "-url", "http://snix:8090",
      "-routes", "/cheap=80,/expensive=20", "-rate", str(rate), "-settle", "10s", "-d", f"{secs}s")
    th = threading.Thread(target=sampler)
    th.start()
    k("wait", "pod/loadgen", "--for=jsonpath={.status.phase}=Succeeded", "--timeout=180s")
    end = time.time()
    stop.set()
    th.join()
    out = k("logs", "loadgen")
    k("delete", "pod", "loadgen", "--now")
    return out, [s for t, s in samples if end - secs <= t <= end - 1], started


def field(pattern, text, default="?"):
    m = re.search(pattern, text)
    return m[1] if m else default


def common(out, window):
    first, last = window[0], window[-1]
    served = [total(b, "snix_request_duration_seconds_count") - total(a, "snix_request_duration_seconds_count")
              for a, b in zip(first, last)]
    everything = sum(served) or 1
    delta = lambda name, **w: sum(total(b, name, **w) - total(a, name, **w) for a, b in zip(first, last))
    return {
        "good": field(r"goodput: (\S+)", out),
        "p50": field(r"2xx only.*?p50=(\S+)", out),
        "p99": field(r"2xx only.*?p99=(\S+)", out),
        "statuses": field(r"statuses (map\[.*?\])", out),
        "noresp": field(r"(\d+) no-response", out),
        "dropped": field(r"dropped=(\d+)", out),
        "split": "/".join(f"{100*s/everything:.0f}" for s in served),
        "hedges": 100 * delta("snix_hedges_total", result="fired") / everything,
    }, delta


def limits(runs):
    print(f"{'rate':>5} {'run':>3} {'snix':>4} {'2xx/s':>7} {'p50':>6} {'p99':>6} "
          f"{'limit/backend':>13} {'peak@backend':>12} {'waiting':>7} {'hedged':>6}  split%  statuses")
    for rate in (300, 2000):
        for run in range(1, runs + 1):
            for n in COUNTS:
                reps = restart_snix(n)
                backs = [p["metadata"]["name"] for p in pods("backend")[0]]
                out, window, started = drive(reps, rate, 30)
                c, _ = common(out, window)
                lim = statistics.mean(sum(total(r, "snix_backend_limit") for r in s) for s in window) / len(backs)
                wait = max(sum(total(r, "snix_queue_waiting") for r in s) for s in window)
                # The backend's own count, not snix's: peak per 5s, as the backend saw it.
                peaks = [int(x) for b in backs for x in
                         re.findall(r"peak=(\d+)", k("logs", b, f"--since-time={started}"))[2:]]
                print(f"{rate:>5} {run:>3} {n:>4} {c['good']:>7} {c['p50']:>6} {c['p99']:>6} {lim:>13.1f} "
                      f"{statistics.median(peaks):>5.0f}/{max(peaks):<6} {wait:>7.0f} {c['hedges']:>5.1f}%  "
                      f"{c['split']}  {c['statuses']} noresp={c['noresp']} dropped={c['dropped']}", flush=True)


def health(runs):
    k("apply", "-f", "-", input=json.dumps(FLAKY))
    k("wait", "pod/backend-flaky", "--for=condition=Ready", "--timeout=60s")
    flaky = json.loads(k("get", "pod", "backend-flaky", "-o", "json"))["status"]["podIP"] + ":8080"
    print(f"flaky backend {flaky}: 503 for half its requests")
    print(f"{'run':>3} {'snix':>4} {'p99':>6} {'503s from flaky':>15} {'deaths':>6} {'seen dead by: none/some/all (% of time)':>40}  split%  client statuses")
    for run in range(1, runs + 1):
        for n in COUNTS:
            reps = restart_snix(n)
            out, window, started = drive(reps, 300, 60)
            c, delta = common(out, window)
            views = collections.Counter()
            for s in window:
                dead = sum(1 for r in s if total(r, "snix_backend_state", backend=flaky, state="dead")
                           + total(r, "snix_backend_state", backend=flaky, state="half_open"))
                views["none" if dead == 0 else "all" if dead == n else "some"] += 1
            pct = "/".join(f"{100*views[v]/len(window):.0f}" for v in ("none", "some", "all"))
            errs = delta("snix_backend_attempt_duration_seconds_count", backend=flaky, result="error")
            deaths = sum(k("logs", r, f"--since-time={started}").count(f"{flaky} probation -> dead") for r in reps)
            print(f"{run:>3} {n:>4} {c['p99']:>6} {errs:>15.0f} {deaths:>6} {pct:>40}  {c['split']}  "
                  f"{c['statuses']} noresp={c['noresp']}", flush=True)


def main():
    part = sys.argv[1] if len(sys.argv) > 1 else ""
    if part not in ("limits", "health"):
        sys.exit(__doc__)
    runs = int(sys.argv[2]) if len(sys.argv) > 2 else 3
    proxy = subprocess.Popen(K + ["proxy", f"--port={PORT}"], stdout=subprocess.DEVNULL)
    try:
        time.sleep(1)
        {"limits": limits, "health": health}[part](runs)
    finally:  # always leave the cluster as the yaml files describe it
        proxy.terminate()
        k("delete", "pod", "loadgen", "backend-flaky", "--ignore-not-found", "--now", check=False)
        k("apply", "-f", "snix.yaml", "-f", "backend.yaml", check=False)


main()
