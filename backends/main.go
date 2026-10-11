package main

import (
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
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
)

func main() {
	flag.Parse()
	start := time.Now()
	body := strings.Repeat("x", *bodyBytes)

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		delay := *baseMs + *jitterMs*(rand.Float64()*2-1)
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
