package main

import (
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// routeMix is a weighted set of paths to fire at the proxy. Weights are
// relative, so "/cheap=80,/expensive=20" means 80% cheap.
//
// A mix matters because a single set of percentiles over mixed traffic
// averages the routes back together — and a global p99 over 80% cheap
// and 20% expensive traffic mostly just reports the expensive route's
// p50. That is the same mistake per-route scoring exists to avoid, so
// the output below breaks latency down per route as well.
type routeMix struct {
	paths    []string // one entry per weight unit, for cheap weighted picking
	distinct []string
}

func parseMix(spec string) routeMix {
	var m routeMix
	for _, pair := range strings.Split(spec, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		path, weightText, ok := strings.Cut(pair, "=")
		weight := 1
		if ok {
			var err error
			weight, err = strconv.Atoi(strings.TrimSpace(weightText))
			if err != nil || weight < 1 {
				panic(fmt.Sprintf("bad -routes weight in %q", pair))
			}
		}
		path = strings.TrimSpace(path)
		m.distinct = append(m.distinct, path)
		for i := 0; i < weight; i++ {
			m.paths = append(m.paths, path)
		}
	}
	return m
}

func (m routeMix) pick() string { return m.paths[rand.IntN(len(m.paths))] }

func main() {
	url := flag.String("url", "http://localhost:8080/", "target URL, or base URL when -routes is set")
	routes := flag.String("routes", "", `weighted path mix, e.g. "/cheap=80,/expensive=20"; empty means hit -url directly`)
	conc := flag.Int("c", 20, "concurrent workers")
	dur := flag.Duration("d", 20*time.Second, "test duration")
	flag.Parse()

	base := strings.TrimRight(*url, "/")
	mix := parseMix(*routes)

	var (
		mu       sync.Mutex
		lat      []time.Duration
		perRoute = map[string][]time.Duration{}
		statuses = map[int]int{}
		errs     int
	)

	client := &http.Client{Timeout: 10 * time.Second}
	deadline := time.Now().Add(*dur)

	var wg sync.WaitGroup
	for i := 0; i < *conc; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				target, route := *url, ""
				if len(mix.paths) > 0 {
					route = mix.pick()
					target = base + route
				}

				t0 := time.Now()
				resp, err := client.Get(target)
				d := time.Since(t0)

				mu.Lock()
				if err != nil {
					errs++
				} else {
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					statuses[resp.StatusCode]++
					lat = append(lat, d)
					if route != "" {
						perRoute[route] = append(perRoute[route], d)
					}
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	// Nearest-rank percentiles by sorted position: simplest correct
	// method, not a statistical estimate.
	percentiles := func(xs []time.Duration) func(float64) time.Duration {
		sort.Slice(xs, func(i, j int) bool { return xs[i] < xs[j] })
		return func(p float64) time.Duration {
			if len(xs) == 0 {
				return 0
			}
			return xs[int(float64(len(xs)-1)*p)]
		}
	}

	pct := percentiles(lat)
	fmt.Printf("requests:   %d ok, %d transport errors\n", len(lat), errs)
	fmt.Printf("statuses:   %v\n", statuses)
	fmt.Printf("throughput: %.1f req/s\n", float64(len(lat))/dur.Seconds())
	fmt.Printf("latency:    p50=%v p95=%v p99=%v max=%v\n",
		pct(0.50).Round(time.Millisecond), pct(0.95).Round(time.Millisecond),
		pct(0.99).Round(time.Millisecond), pct(1.0).Round(time.Millisecond))

	if len(mix.distinct) == 0 {
		return
	}
	sort.Strings(mix.distinct)
	for _, route := range mix.distinct {
		xs := perRoute[route]
		rp := percentiles(xs)
		fmt.Printf("  %-12s n=%-7d p50=%v p95=%v p99=%v max=%v\n", route, len(xs),
			rp(0.50).Round(time.Millisecond), rp(0.95).Round(time.Millisecond),
			rp(0.99).Round(time.Millisecond), rp(1.0).Round(time.Millisecond))
	}
}
