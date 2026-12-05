// loadgen fires traffic at the proxy and reports what came back.
//
// Two drivers, and the difference decides what every number here
// means.
//
// Closed loop (-c N): N workers, each sending the next request only
// once the last one answered. Offered load is therefore a *result*
// of the system's speed, not an input to it. When the proxy slows
// down, the load generator slows down with it — so a closed-loop test
// can never overload anything, and its throughput and latency numbers
// are two views of the same quantity (N / latency = throughput, by
// definition). Every Snix benchmark before this one was closed loop,
// which is fine for comparing routing choices at a fixed client
// count and useless for anything about capacity.
//
// Open loop (-rate R): arrivals happen on a clock at R/s regardless
// of whether anything is answering, which is how real traffic
// behaves — users do not wait for your p99 before clicking again.
// This is the only driver that can push a system past its capacity,
// so it is the only one that can measure admission control, queueing,
// load shedding, or where the latency curve turns vertical.
//
// Three deliberate choices in the open-loop driver:
//
//   - Latency is measured from a request's *scheduled* arrival time,
//     not from when the goroutine actually got to send it. If the
//     generator falls behind, that delay belongs in the measurement.
//     Timing from the actual send instead is "coordinated omission":
//     the system stalls, the generator stalls with it, the requests
//     that would have recorded the worst latencies are never sent at
//     all, and the percentiles come out looking excellent precisely
//     when the system is at its worst.
//
//   - Inter-arrival gaps are exponential (Poisson arrivals) by
//     default, not uniform. Evenly spaced arrivals are the single
//     best case for a queue and the one case that never occurs: real
//     arrivals clump, and clumping is what builds queues. Uniform is
//     available via -arrival uniform to show the difference.
//
//   - A cap on concurrent requests (-max-inflight) exists only so the
//     generator cannot die, and anything it refuses is counted and
//     reported as `dropped`. A run with drops is not a valid
//     measurement — the generator became the bottleneck, so the
//     numbers describe the generator. It says so loudly rather than
//     quietly reporting a nice p99.
package main

import (
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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

// sample is one completed request.
type sample struct {
	route  string
	d      time.Duration
	status int  // 0 when the request never got an HTTP response
	failed bool // transport error / client timeout
}

// result is everything one run (or one rate step) produced.
type result struct {
	label string

	offered int // arrivals the clock produced
	sent    int // arrivals actually dispatched
	dropped int // refused by -max-inflight: measurement invalid

	wall      time.Duration
	maxLag    time.Duration // worst gap between scheduled and actual send
	maxFlight int

	samples []sample
}

func (r *result) add(s sample) { r.samples = append(r.samples, s) }

// percentiles returns a nearest-rank lookup over xs, sorting in place.
// Simplest correct method, not a statistical estimate.
func percentiles(xs []time.Duration) func(float64) time.Duration {
	sort.Slice(xs, func(i, j int) bool { return xs[i] < xs[j] })
	return func(p float64) time.Duration {
		if len(xs) == 0 {
			return 0
		}
		return xs[int(float64(len(xs)-1)*p)]
	}
}

func latencies(ss []sample, keep func(sample) bool) []time.Duration {
	out := make([]time.Duration, 0, len(ss))
	for _, s := range ss {
		if keep(s) {
			out = append(out, s.d)
		}
	}
	return out
}

func line(name string, xs []time.Duration) string {
	p := percentiles(xs)
	return fmt.Sprintf("  %-14s n=%-8d p50=%-8v p95=%-8v p99=%-8v max=%v", name, len(xs),
		p(0.50).Round(time.Millisecond), p(0.95).Round(time.Millisecond),
		p(0.99).Round(time.Millisecond), p(1.0).Round(time.Millisecond))
}

func (r *result) report(mix routeMix) {
	statuses := map[int]int{}
	var failed, ok2xx int
	for _, s := range r.samples {
		if s.failed {
			failed++
			continue
		}
		statuses[s.status]++
		if s.status >= 200 && s.status < 300 {
			ok2xx++
		}
	}

	secs := r.wall.Seconds()
	answered := len(r.samples) - failed

	fmt.Printf("\n== %s ==\n", r.label)
	if r.dropped > 0 {
		fmt.Printf("!! %d of %d arrivals dropped by -max-inflight: the generator was the\n"+
			"!! bottleneck, so these numbers describe the generator. Raise -max-inflight\n"+
			"!! or lower the rate and re-run.\n", r.dropped, r.offered)
	}
	// A transport error means nothing answered at all — no connection,
	// or none completed. Called out separately and loudly because it
	// is categorically different from a server that answered with a
	// refusal, and because at any serious rate it almost always means
	// the proxy itself is gone rather than that the test found
	// something.
	//
	// Learned the hard way, 28 Nov 2026: these used to be counted into
	// the shed percentage, so a proxy that died three seconds into a
	// thirty second run reported "shed: 95.96%, p50=1ms" — which reads
	// exactly like a healthy proxy shedding an overload. The run that
	// exposed it was a fault experiment, which is precisely where
	// transport errors are expected and therefore where the
	// misreporting would have been believed.
	if failed > 0 {
		pct := 100 * float64(failed) / float64(max(len(r.samples), 1))
		fmt.Printf("!! %d of %d requests got NO response at all (%.1f%%) — connection refused,\n"+
			"!! reset or client timeout. Not shedding: nothing answered. Check the proxy is\n"+
			"!! still alive before reading anything below.\n", failed, len(r.samples), pct)
	}
	fmt.Printf("arrivals:   offered=%d sent=%d dropped=%d  max-inflight-seen=%d  worst-send-lag=%v\n",
		r.offered, r.sent, r.dropped, r.maxFlight, r.maxLag.Round(time.Millisecond))
	fmt.Printf("answers:    %d answered, %d no-response, statuses %v\n", answered, failed, statuses)

	// Throughput counts every answer; goodput counts only the useful
	// ones. Shedding makes throughput look fine while goodput falls,
	// so reporting one without the other hides the whole effect
	// admission control is being judged on.
	//
	// shed is deliberately a share of *answers*, not of requests: it
	// means "of the responses a server gave me, how many were a
	// refusal". Requests that got no response are not shed and are
	// reported above instead.
	fmt.Printf("throughput: %.1f answers/s   goodput: %.1f 2xx/s   shed: %.2f%% of answers\n",
		float64(answered)/secs, float64(ok2xx)/secs,
		100*float64(answered-ok2xx)/float64(max(answered, 1)))

	// Answered requests only. Including the no-response ones would mix
	// in connection-refused timings of a few microseconds and drag
	// every percentile down — the faster the failure, the healthier
	// the run would look.
	fmt.Println(line("answered", latencies(r.samples, func(s sample) bool { return !s.failed })))
	if failed > 0 {
		fmt.Println(line("no-response", latencies(r.samples, func(s sample) bool { return s.failed })))
	}
	fmt.Println(line("2xx only", latencies(r.samples, func(s sample) bool {
		return !s.failed && s.status >= 200 && s.status < 300
	})))
	// A shed request is fast by construction, so leaving 503s in the
	// "all" figure makes a saturated proxy look quicker the more it
	// refuses. Both rows are printed so that effect is visible rather
	// than averaged away.
	if n := latencies(r.samples, func(s sample) bool { return !s.failed && s.status == 503 }); len(n) > 0 {
		fmt.Println(line("503 only", n))
	}

	if len(mix.distinct) == 0 {
		return
	}
	seen := map[string]bool{}
	var routes []string
	for _, p := range mix.distinct {
		if !seen[p] {
			seen[p] = true
			routes = append(routes, p)
		}
	}
	sort.Strings(routes)
	for _, route := range routes {
		fmt.Println(line(route, latencies(r.samples, func(s sample) bool {
			return s.route == route && !s.failed
		})))
	}
}

func main() {
	url := flag.String("url", "http://localhost:8090/", "target URL, or base URL when -routes is set")
	routes := flag.String("routes", "", `weighted path mix, e.g. "/cheap=80,/expensive=20"; empty means hit -url directly`)
	conc := flag.Int("c", 20, "closed-loop worker count; used only when -rate and -rates are unset")
	rate := flag.Float64("rate", 0, "open-loop arrival rate in req/s (0 = closed loop)")
	rates := flag.String("rates", "", `open-loop rate steps, e.g. "250,500,1000,2000"; one -d run per step`)
	dur := flag.Duration("d", 20*time.Second, "measured duration (per step when -rates is set)")
	settle := flag.Duration("settle", 0, "discard this long at the start of each step, so latency EWMAs can adapt")
	arrival := flag.String("arrival", "poisson", "open-loop inter-arrival distribution: poisson or uniform")
	maxInflight := flag.Int("max-inflight", 20000, "generator safety cap on concurrent requests; a drop guard, NOT a pool size")
	idlePerHost := flag.Int("idle-conns", 512, "idle connections kept per target host")
	timeout := flag.Duration("timeout", 10*time.Second, "per-request client timeout")
	flag.Parse()

	if *arrival != "poisson" && *arrival != "uniform" {
		fmt.Fprintf(os.Stderr, "-arrival must be poisson or uniform, got %q\n", *arrival)
		os.Exit(2)
	}

	base := strings.TrimRight(*url, "/")
	mix := parseMix(*routes)

	// Transport sized for the open-loop driver: at 4,000 req/s with
	// 50ms service time there are ~200 requests in flight, and Go's
	// default of 2 idle connections per host would make every one past
	// the second pay a fresh TCP connect — measured as proxy latency.
	// Same bug, and the same fix, as the proxy's own transport.
	//
	// Sized from -idle-conns, deliberately NOT from -max-inflight.
	// Those were the same number once, and it was a real bug: the
	// safety cap defaults to 20,000, so the pool was allowed 20,000
	// idle connections *per host*. Across a five-backend pool that is
	// up to 100,000 retained connections, each holding read and write
	// buffers, and it cost gigabytes — enough that long runs were
	// killed mid-benchmark on a 7.6GB machine, twice, with no
	// explanation.
	//
	// They are unrelated quantities. -max-inflight is a drop guard
	// answering "at what point has the generator itself become the
	// bottleneck"; -idle-conns answers "how many warm connections are
	// worth keeping". Sharing one number let a value chosen to be
	// safely enormous size something that must not be.
	client := &http.Client{
		Timeout: *timeout,
		Transport: &http.Transport{
			MaxIdleConns:        *idlePerHost * 8,
			MaxIdleConnsPerHost: *idlePerHost,
			MaxConnsPerHost:     0,
		},
	}

	target := func() (string, string) {
		if len(mix.paths) == 0 {
			return *url, ""
		}
		route := mix.pick()
		return base + route, route
	}

	switch {
	case *rates != "":
		for _, text := range strings.Split(*rates, ",") {
			text = strings.TrimSpace(text)
			if text == "" {
				continue
			}
			r, err := strconv.ParseFloat(text, 64)
			if err != nil || r <= 0 {
				fmt.Fprintf(os.Stderr, "bad -rates entry %q\n", text)
				os.Exit(2)
			}
			res := runOpen(client, target, r, *dur, *settle, *arrival, *maxInflight)
			res.report(mix)
		}
	case *rate > 0:
		runOpen(client, target, *rate, *dur, *settle, *arrival, *maxInflight).report(mix)
	default:
		runClosed(client, target, *conc, *dur).report(mix)
	}
}

// runClosed is the original driver, kept unchanged in behaviour so
// every benchmark recorded before the open-loop work still reproduces.
func runClosed(client *http.Client, target func() (string, string), conc int, dur time.Duration) *result {
	res := &result{label: fmt.Sprintf("closed loop, c=%d, d=%v", conc, dur), wall: dur}

	var mu sync.Mutex
	deadline := time.Now().Add(dur)

	var wg sync.WaitGroup
	for i := 0; i < conc; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				url, route := target()
				t0 := time.Now()
				resp, err := client.Get(url)
				d := time.Since(t0)

				s := sample{route: route, d: d}
				if err != nil {
					s.failed = true
				} else {
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					s.status = resp.StatusCode
				}

				mu.Lock()
				res.offered++
				res.sent++
				res.add(s)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	res.maxFlight = conc
	return res
}

// runOpen is the open-loop driver: arrivals on a clock, latency from
// the scheduled arrival time. See the package doc for why both of
// those matter.
func runOpen(client *http.Client, target func() (string, string), rate float64,
	dur, settle time.Duration, arrival string, maxInflight int) *result {

	res := &result{
		label: fmt.Sprintf("open loop, rate=%.0f/s, arrival=%s, d=%v, settle=%v",
			rate, arrival, dur, settle),
		wall: dur,
	}

	gap := func() time.Duration {
		if arrival == "uniform" {
			return time.Duration(float64(time.Second) / rate)
		}
		// Exponential inter-arrivals: the gaps of a Poisson process.
		return time.Duration(rand.ExpFloat64() / rate * float64(time.Second))
	}

	start := time.Now()
	measureFrom := start.Add(settle)
	stop := measureFrom.Add(dur)

	var (
		mu       sync.Mutex
		inflight atomic.Int64
		slots    = make(chan struct{}, maxInflight)
		wg       sync.WaitGroup
	)

	next := start
	for {
		next = next.Add(gap())
		if next.After(stop) {
			break
		}
		// Below ~200µs a Sleep costs more than the gap it is waiting
		// out, so arrivals that close together are fired as a burst.
		// That is also what a Poisson process does, so nothing is
		// distorted; it just means the generator cannot resolve gaps
		// finer than this, which worst-send-lag will show.
		if d := time.Until(next); d > 200*time.Microsecond {
			time.Sleep(d)
		}

		scheduled := next
		lag := time.Since(scheduled)

		mu.Lock()
		res.offered++
		if lag > res.maxLag {
			res.maxLag = lag
		}
		mu.Unlock()

		select {
		case slots <- struct{}{}:
		default:
			mu.Lock()
			res.dropped++
			mu.Unlock()
			continue
		}

		if n := int(inflight.Add(1)); n > res.maxFlight {
			// Racy by a request or two and deliberately unguarded:
			// this is a rough high-water mark for reading the run,
			// not a measurement anything depends on.
			res.maxFlight = n
		}

		url, route := target()
		mu.Lock()
		res.sent++
		mu.Unlock()

		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots; inflight.Add(-1) }()

			resp, err := client.Get(url)
			// From `scheduled`, not from now: see the package doc on
			// coordinated omission.
			s := sample{route: route, d: time.Since(scheduled)}
			if err != nil {
				s.failed = true
			} else {
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				s.status = resp.StatusCode
			}

			// Settle-window arrivals are driven but not measured, so
			// the EWMAs and the hedge budget are warm before the
			// numbers start counting.
			if scheduled.Before(measureFrom) {
				return
			}
			mu.Lock()
			res.add(s)
			mu.Unlock()
		}()
	}
	wg.Wait()
	return res
}
