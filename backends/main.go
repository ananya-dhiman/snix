package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

var (
	port         = flag.Int("port", 9001, "listen port")
	name         = flag.String("name", "backend", "id used in logs")
	baseMs       = flag.Float64("base-ms", 10, "typical response time in ms")
	jitterMs     = flag.Float64("jitter-ms", 3, "uniform +/- jitter around base in ms")
	spikeProb    = flag.Float64("spike-prob", 0, "probability a request hits a slow spike (GC pause, cache miss)")
	spikeMs      = flag.Float64("spike-ms", 500, "extra delay added on a spike")
	errorRate    = flag.Float64("error-rate", 0, "fraction of requests answered with 503")
	bodyBytes    = flag.Int("size", 1024, "response body size in bytes")
	degradeAfter = flag.Duration("degrade-after", 0, "after this long, latency is multiplied by -degrade-factor (0 = never)")
	degradeFac   = flag.Float64("degrade-factor", 5, "latency multiplier once degraded")

	// Per-route costs are the point of the route-scoring benchmark: one
	// backend can be fine on one path and slow on another, which is
	// what a single latency number per backend cannot express.
	routeCost = flag.String("route-cost", "", `per-route base latency, e.g. "/cheap=5,/expensive=50" (ms); paths not listed use -base-ms`)

	// Workers bounds concurrency. Without it every request gets its own
	// goroutine and a plain Sleep, so latency is independent of load and
	// no amount of misrouting can ever make a backend slower — which
	// hides exactly the harm that bad routing causes. With a bound,
	// requests past the limit queue, and queueing time shows up in the
	// response the client sees.
	workers = flag.Int("workers", 0, "max requests served concurrently; 0 = unlimited")

	// What fraction of a request's time is real CPU work rather than
	// sleeping. 0 = all sleep (the original behaviour), 1 = all CPU.
	//
	// This is not a detail — it decides whether a container CPU limit
	// means anything at all. Sleeping parks the goroutine and consumes
	// no CPU, so a quota is irrelevant to it: measured 28 Nov 2026,
	// cutting a container from 1.0 to 0.1 cpus left median latency at
	// 6ms against an unthrottled 5ms. Every "noisy neighbour" or
	// "capacity cut" experiment run against a sleeping backend
	// measures nothing, and would have cheerfully reported that an
	// adaptive concurrency limit tracks capacity changes it had never
	// once been shown.
	//
	// A fraction rather than a sleep/cpu switch, because the two
	// extremes are both wrong for this harness. All-sleep makes CPU
	// quotas invisible. All-CPU makes one core serve exactly one
	// request at a time, so the correct concurrency limit collapses
	// to ~1 and sits on the controller's floor — where a controller
	// that works and a controller that has given up look identical.
	//
	// A real request does some computing and some waiting, and the
	// mix is what makes capacity both high enough to measure and
	// genuinely CPU-bound: the sleeping part keeps parallel capacity
	// well above the floor, while the CPU part makes it scale with
	// the container's share.
	cpuFrac = flag.Float64("cpu-frac", 0, "fraction of each request's time spent on real CPU work rather than sleeping (0 = all sleep, so --cpus does nothing)")

	// shutdownDelay is how long the backend keeps serving after
	// SIGTERM before it stops accepting: the window in which whoever
	// routes to it (snix's DNS poll, kube-proxy, an ingress) notices it
	// is leaving. Same idea as snix's own -shutdown-delay, from the
	// other side; in Kubernetes it is usually a preStop sleep.
	//
	// 0 by default, deliberately: a backend that exits the instant it
	// is told to is common in practice, and it is the case that shows
	// snix's passive health and retries covering for it. Measured 18
	// Dec 2026, scale 6 -> 3 at 400 req/s: 13 x 502 with 0.
	//
	// Only useful where the platform stops advertising the backend at
	// SIGTERM, as Kubernetes does. Docker's DNS lists a container until
	// it exits, so under Compose the delay changes nothing (see
	// docker/discovery.yml).
	shutdownDelay = flag.Duration("shutdown-delay", 0, "keep serving this long after SIGTERM before draining (0 = exit at once)")
)

// parseRouteCost reads "/cheap=5,/expensive=50" into a path -> ms map.
func parseRouteCost(spec string) map[string]float64 {
	out := map[string]float64{}
	for _, pair := range strings.Split(spec, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		path, msText, ok := strings.Cut(pair, "=")
		if !ok {
			log.Fatalf("bad -route-cost entry %q, want /path=ms", pair)
		}
		ms, err := strconv.ParseFloat(strings.TrimSpace(msText), 64)
		if err != nil {
			log.Fatalf("bad -route-cost latency in %q: %v", pair, err)
		}
		out[strings.TrimSpace(path)] = ms
	}
	return out
}

// sink keeps the calibration loop from being optimised away. Package
// level and written on every iteration, so the compiler cannot prove
// the work is dead.
var sink uint64

// burnIters is how many loop iterations approximate one millisecond of
// CPU at this machine's full speed, measured once at startup.
//
// Calibrated rather than hardcoded because the whole point is to
// consume a real fraction of a real core, and that constant differs
// per machine, per container and per CPU governor. A hardcoded number
// would silently mean something different everywhere it ran.
var burnIters uint64

func calibrate() {
	const sampleFor = 50 * time.Millisecond
	var n uint64
	start := time.Now()
	for time.Since(start) < sampleFor {
		// Batched so the clock read is not the thing being measured.
		for i := 0; i < 1000; i++ {
			sink = sink*6364136223846793005 + 1442695040888963407
		}
		n += 1000
	}
	elapsed := time.Since(start)
	burnIters = uint64(float64(n) / float64(elapsed.Milliseconds()))
	if burnIters == 0 {
		burnIters = 1000
	}
}

// burn spends roughly ms milliseconds of CPU doing real work.
//
// Deliberately a fixed amount of work rather than a loop until a
// wall-clock deadline. A deadline-driven loop would finish on time no
// matter how little CPU it was given — it would just do less work —
// so throttling would not change the latency and the experiment would
// show nothing. Fixed work is what makes a CPU quota visible as
// latency.
func burn(ms float64) {
	iters := uint64(ms * float64(burnIters))
	var acc uint64 = sink
	for i := uint64(0); i < iters; i++ {
		acc = acc*6364136223846793005 + 1442695040888963407
	}
	sink = acc
}

func main() {
	flag.Parse()
	if *cpuFrac < 0 || *cpuFrac > 1 {
		log.Fatalf("-cpu-frac must be between 0 and 1, got %v", *cpuFrac)
	}
	if *cpuFrac > 0 {
		calibrate()
		log.Printf("%s calibrated: %d iterations ~= 1ms of CPU (cpu-frac %.2f)",
			*name, burnIters, *cpuFrac)
	}
	start := time.Now()
	body := strings.Repeat("x", *bodyBytes)
	costs := parseRouteCost(*routeCost)

	// Buffered channel as a counting semaphore. nil when unlimited: a
	// receive/send on a nil channel blocks forever, so the guard has to
	// be skipped rather than left empty.
	var slots chan struct{}
	if *workers > 0 {
		slots = make(chan struct{}, *workers)
	}

	// Ground truth on concurrency, independent of whatever the proxy
	// believes. A proxy-side in-flight count is a claim; this is the
	// measurement that checks it.
	var inflight, peak, served atomic.Int64
	go func() {
		for range time.Tick(5 * time.Second) {
			log.Printf("%s CONCURRENCY now=%d peak=%d served=%d",
				*name, inflight.Load(), peak.Swap(0), served.Swap(0))
		}
	}()

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		n := inflight.Add(1)
		served.Add(1)
		for {
			old := peak.Load()
			if n <= old || peak.CompareAndSwap(old, n) {
				break
			}
		}
		defer inflight.Add(-1)

		if slots != nil {
			slots <- struct{}{}
			defer func() { <-slots }()
		}

		base := *baseMs
		if cost, ok := costs[r.URL.Path]; ok {
			base = cost
		}
		delay := base + *jitterMs*(rand.Float64()*2-1)
		if rand.Float64() < *spikeProb {
			delay += *spikeMs
		}
		if *degradeAfter > 0 && time.Since(start) > *degradeAfter {
			delay *= *degradeFac
		}
		if delay < 0 {
			delay = 0
		}
		// Split the request's time between real work and waiting. The
		// CPU half is what a container quota throttles; the sleeping
		// half is what lets many requests be in flight at once.
		if cpuMs := delay * *cpuFrac; cpuMs > 0 {
			burn(cpuMs)
		}
		if sleepMs := delay * (1 - *cpuFrac); sleepMs > 0 {
			time.Sleep(time.Duration(sleepMs * float64(time.Millisecond)))
		}

		status := http.StatusOK
		if rand.Float64() < *errorRate {
			status = http.StatusServiceUnavailable
		}
		w.WriteHeader(status)
		if status == http.StatusOK {
			fmt.Fprint(w, body)
		}
		log.Printf("%s %s %d %.1fms", *name, r.URL.Path, status, delay)
	})

	srv := &http.Server{Addr: fmt.Sprintf(":%d", *port)}
	log.Printf("%s listening on :%d", *name, *port)

	if *shutdownDelay == 0 {
		// The old behaviour, unchanged: SIGTERM kills at once.
		log.Fatal(srv.ListenAndServe())
	}

	sig, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	go func() {
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()
	<-sig.Done()
	stop()

	// Keep serving, but on Connection: close, so a client holding a
	// pooled keep-alive connection is pushed to reconnect — and by the
	// time it does, it has hopefully stopped picking this backend.
	log.Printf("%s SIGTERM: serving %v more, keep-alives off", *name, *shutdownDelay)
	srv.SetKeepAlivesEnabled(false)
	time.Sleep(*shutdownDelay)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("%s drain incomplete: %v", *name, err)
	}
	log.Printf("%s stopped", *name)
}
