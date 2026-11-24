package main

import (
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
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

func main() {
	flag.Parse()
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

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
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
		time.Sleep(time.Duration(delay * float64(time.Millisecond)))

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

	log.Printf("%s listening on :%d", *name, *port)
	log.Fatal(http.ListenAndServe(fmt.Sprintf(":%d", *port), nil))
}
