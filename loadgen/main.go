package main

import (
	"flag"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"time"
)

func main() {
	url := flag.String("url", "http://localhost:8080/", "target URL")
	conc := flag.Int("c", 20, "concurrent workers")
	dur := flag.Duration("d", 20*time.Second, "test duration")
	flag.Parse()

	var (
		mu       sync.Mutex
		lat      []time.Duration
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
				t0 := time.Now()
				resp, err := client.Get(*url)
				d := time.Since(t0)
				mu.Lock()
				if err != nil {
					errs++
				} else {
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					statuses[resp.StatusCode]++
					lat = append(lat, d)
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	pct := func(p float64) time.Duration {
		if len(lat) == 0 {
			return 0
		}
		return lat[int(float64(len(lat)-1)*p)]
	}

	fmt.Printf("requests:   %d ok, %d transport errors\n", len(lat), errs)
	fmt.Printf("statuses:   %v\n", statuses)
	fmt.Printf("throughput: %.1f req/s\n", float64(len(lat))/dur.Seconds())
	fmt.Printf("latency:    p50=%v p95=%v p99=%v max=%v\n",
		pct(0.50).Round(time.Millisecond), pct(0.95).Round(time.Millisecond),
		pct(0.99).Round(time.Millisecond), pct(1.0).Round(time.Millisecond))
}
