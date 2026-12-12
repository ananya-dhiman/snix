package main

import (
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	"snix/proxy/admit"
	"snix/proxy/backendinfo"
	"snix/proxy/budget"
	"snix/proxy/handler"
	"snix/proxy/healthcheck"
	"snix/proxy/limit"
	"snix/proxy/listener"
	"snix/proxy/registry"
)

const banner = "\033[92m" +
	` ████  █   █  █████  █   █` + "\n" +
	`█      ██  █    █    █   █` + "\n" +
	`█      █ █ █    █     █ █` + "\n" +
	` ███   █  ██    █      █` + "\n" +
	`    █  █   █    █     █ █` + "\n" +
	`    █  █   █    █    █   █` + "\n" +
	`████   █   █  █████  █   █` + "\n" +
	"\033[0m"

func main() {
	addr := flag.String("listen", ":8090", "proxy listen address")
	backends := flag.String("backends", "backend-1=localhost:9001,backend-2=localhost:9002",
		`comma-separated backend pool, "id=host:port" or just "host:port" to auto-name`)
	hedge := flag.Bool("hedge", true, "race a second backend when the primary passes its latency threshold")
	hedgeThreshold := flag.Float64("hedge-threshold", 0, "hedge after this many times a route's expected latency (0 = built-in default)")
	hedgeBudget := flag.Float64("hedge-budget", 0.05, "ceiling on hedges as a share of requests")
	retry := flag.Bool("retry", true, "on a failed attempt, fail over once to a different backend")
	retryBudget := flag.Float64("retry-budget", 0.10, "ceiling on retries as a share of requests; a separate bucket from -hedge-budget")
	perRoute := flag.Bool("per-route", true, "score latency per (backend, route); false scores one number per backend")
	// Admission control. Defaults to off, so every benchmark recorded
	// before this milestone reproduces unchanged.
	limitMode := flag.String("limit", "off", "concurrency limit per backend: off | fixed | adaptive")
	maxConn := flag.Int("maxconn", 8, "in-flight ceiling per backend; used by -limit fixed only (adaptive always starts at -limit-min and grows)")
	queueDepth := flag.Int("queue-depth", 256, "max waiting requests proxy-wide; 0 = shed instead of queueing")
	queueTimeout := flag.Duration("queue-timeout", 200*time.Millisecond, "longest a request waits for a slot, inside its request timeout")

	// One flag per limit.Policy field, for the same reason the hedge
	// threshold got one: these numbers are found by benchmark, and a
	// sweep that needs a recompile per value does not get run.
	smoothing := flag.Float64("limit-smoothing", limit.Default.Smoothing, "share of each controller update that is the new value; small = slow")
	limitMin := flag.Float64("limit-min", limit.Default.Min, "floor on the adaptive limit")
	limitMax := flag.Float64("limit-max", limit.Default.Max, "ceiling on the adaptive limit")
	limitFloor := flag.Float64("limit-floor", limit.Default.Floor, "lowest gradient a single update may act on")
	limitProbe := flag.Float64("limit-probe", limit.Default.Probe, "growth headroom, as a multiple of sqrt(limit)")
	flag.Parse()

	reg := registry.New()
	for _, b := range parsePool(*backends) {
		reg.Add(b.id, b.addr)
	}
	if len(reg.All()) == 0 {
		log.Fatal("-backends is empty: nowhere to send traffic")
	}

	modes := map[string]backendinfo.LimitMode{
		"off":      backendinfo.LimitOff,
		"fixed":    backendinfo.LimitFixed,
		"adaptive": backendinfo.LimitAdaptive,
	}
	mode, ok := modes[*limitMode]
	if !ok {
		log.Fatalf("-limit must be off, fixed or adaptive, got %q", *limitMode)
	}

	info := backendinfo.New()
	info.PerRoute = *perRoute
	info.Policy = limit.Policy{
		Smoothing: *smoothing,
		Min:       *limitMin,
		Max:       *limitMax,
		Floor:     *limitFloor,
		Probe:     *limitProbe,
	}
	hc := healthcheck.New(reg)
	// A backend back from dead is a cold start — see Reset.
	hc.OnRecover = info.Reset
	h := handler.New(reg, info, hc)

	// admit.New publishes MaxConn and Mode onto info and registers the
	// release hook, so it has to run before anything is served.
	gate := admit.New(info, h, admit.Limits{
		MaxConn:      *maxConn,
		Mode:         mode,
		MaxQueue:     *queueDepth,
		QueueTimeout: *queueTimeout,
	})

	l := listener.New(*addr, h, info, hc, gate)
	l.Hedge = *hedge
	l.HedgeThreshold = *hedgeThreshold
	l.Budget = budget.New(*hedgeBudget, 10)
	l.Retry = *retry
	l.RetryBudget = budget.New(*retryBudget, 20)

	fmt.Print(banner)
	for _, b := range reg.All() {
		log.Printf("backend %s -> %s", b.ID, b.Address)
	}
	log.Printf("limit=%s maxconn=%d queue-depth=%d queue-timeout=%v hedge=%v retry=%v",
		*limitMode, *maxConn, *queueDepth, *queueTimeout, *hedge, *retry)
	log.Fatal(l.Serve())
}

// poolEntry is one parsed -backends element.
type poolEntry struct{ id, addr string }

// parsePool reads the -backends flag: a comma-separated list of
// "id=host:port", or bare "host:port" entries that get named by
// position.
//
// Names matter more than they look. Every metric, log line and
// benchmark table keys on the backend ID, so a stable, chosen name
// ("b4") is worth far more than one derived from an address that may
// change — and under Docker the address is a published port that says
// nothing about which container it reached.
func parsePool(spec string) []poolEntry {
	var out []poolEntry
	for i, entry := range strings.Split(spec, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		id, addr, named := strings.Cut(entry, "=")
		if !named {
			addr = id
			id = fmt.Sprintf("backend-%d", i+1)
		}
		id, addr = strings.TrimSpace(id), strings.TrimSpace(addr)
		if addr == "" {
			log.Fatalf("-backends entry %q has no address", entry)
		}
		out = append(out, poolEntry{id: id, addr: addr})
	}
	return out
}
