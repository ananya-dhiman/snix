package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"snix/proxy/admit"
	"snix/proxy/backendinfo"
	"snix/proxy/budget"
	"snix/proxy/discovery"
	"snix/proxy/handler"
	"snix/proxy/healthcheck"
	"snix/proxy/limit"
	"snix/proxy/listener"
	"snix/proxy/metrics"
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
	// Observability. A separate port, so a scrape never passes through
	// admission control: under overload, exactly when the numbers
	// matter, /metrics on the data port would be shed like any other
	// request. It also keeps internals off the port clients can reach.
	adminAddr := flag.String("admin", ":8091", "admin listen address for /metrics; empty disables it")
	metricRoutes := flag.String("metric-routes", "/cheap,/expensive",
		`routes that get their own metric label; any other path is labelled "other" (bounds cardinality)`)
	// Shutdown. Delay + drain must fit inside whatever grace period
	// the supervisor allows before SIGKILL: Kubernetes' default is
	// 30s, but `docker stop` defaults to 10s (use `docker stop -t 30`).
	shutdownDelay := flag.Duration("shutdown-delay", 5*time.Second,
		"after SIGTERM, keep serving this long (readyz already failing) so load balancers stop sending first")
	drainTimeout := flag.Duration("drain-timeout", 10*time.Second,
		"after the delay, longest to wait for in-flight requests; at least the 5s request timeout")
	probePath := flag.String("probe-path", "/", "path the active health check GETs on a dead backend")
	probeTimeout := flag.Duration("probe-timeout", time.Second, "timeout for one active health probe")
	discover := flag.String("discover", "",
		`find backends by DNS instead of -backends: "name:port", re-resolved every -discover-interval (a headless Service or a scaled compose service)`)
	discoverInterval := flag.Duration("discover-interval", 5*time.Second,
		"how often -discover re-resolves; a backend must keep serving at least this long after SIGTERM for scale-down to lose nothing")
	flag.Parse()

	backendsSet := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "backends" {
			backendsSet = true
		}
	})
	var discHost, discPort string
	if *discover != "" {
		if backendsSet {
			log.Fatal("-backends and -discover are alternatives: pass one")
		}
		var err error
		discHost, discPort, err = net.SplitHostPort(*discover)
		if err != nil || discHost == "" || discPort == "" {
			log.Fatalf("-discover wants name:port, got %q", *discover)
		}
	}

	reg := registry.New()
	if *discover == "" {
		for _, b := range parsePool(*backends) {
			reg.Add(b.id, b.addr)
		}
		if len(reg.All()) == 0 {
			log.Fatal("-backends is empty: nowhere to send traffic")
		}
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
	hc.ProbePath = *probePath
	hc.ProbeTimeout = *probeTimeout
	probeCtx, stopProbes := context.WithCancel(context.Background())
	defer stopProbes()
	hc.Start(probeCtx)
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

	// draining flips once, on SIGTERM, and only ever to true. /readyz
	// reads it; nothing in the request path does.
	var draining atomic.Bool

	var admin *http.Server
	if *adminAddr != "" {
		m := metrics.New(splitList(*metricRoutes))
		l.Metrics = m
		cs := []prometheus.Collector{m, metrics.NewPoolCollector(h, info, hc, m, mode != backendinfo.LimitOff)}
		cs = append(cs, l.Collectors()...)
		cs = append(cs, gate.Collectors()...)
		cs = append(cs, hc.Collectors()...)
		admin = serveAdmin(*adminAddr, cs, &draining)
	}

	// Discovery starts after everything that keeps per-backend state
	// exists, so a removal can clean all of it up. An empty first
	// answer is not fatal, unlike an empty -backends: in Kubernetes
	// snix may well start before any backend pod is ready, and
	// answering 503 until one is beats crash-looping.
	if *discover != "" {
		d := &discovery.DNS{
			Host:     discHost,
			Port:     discPort,
			Interval: *discoverInterval,
			Reg:      reg,
			Remove: func(id string) bool {
				if !info.Remove(id) {
					return false // still in flight
				}
				hc.Remove(id)
				l.Metrics.RemoveBackend(id)
				return true
			},
		}
		d.Run(probeCtx)
		if len(reg.All()) == 0 {
			log.Printf("discovery: %s has no addresses yet; answering 503 until it does", discHost)
		}
	}

	fmt.Print(banner)
	for _, b := range reg.All() {
		log.Printf("backend %s -> %s", b.ID, b.Address)
	}
	log.Printf("limit=%s maxconn=%d queue-depth=%d queue-timeout=%v hedge=%v retry=%v",
		*limitMode, *maxConn, *queueDepth, *queueTimeout, *hedge, *retry)

	// SIGTERM is how Kubernetes, Docker and systemd all ask a process
	// to stop. SIGINT (Ctrl-C) gets the same graceful path.
	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stopSignals()

	serveErr := make(chan error, 1)
	go func() { serveErr <- l.Serve() }()

	select {
	case err := <-serveErr:
		log.Fatal(err) // failed to start, e.g. port already in use
	case <-sigCtx.Done():
	}
	// Restore default signal handling: a second Ctrl-C or SIGTERM now
	// kills at once, for a person who does not want to wait out the
	// drain.
	stopSignals()

	shutdown(l, admin, &draining, stopProbes, *shutdownDelay, *drainTimeout)
	if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Printf("serve: %v", err)
	}
	log.Print("shutdown: done")
}

// shutdown is the graceful stop, in the order that loses nothing:
//
//  1. Fail /readyz. Load balancers stop picking this instance, but
//     only once they notice, which takes seconds: in Kubernetes the
//     endpoint removal runs in parallel with SIGTERM, not before it.
//  2. Stop keep-alives, so clients on pinned connections reconnect
//     and get balanced onto another instance (see StopKeepAlives).
//  3. Keep serving for delay. Requests still arriving are handled
//     normally; stopping now would refuse exactly those.
//  4. Stop accepting and drain in-flight requests, up to drainTimeout.
//  5. Stop the health probes, then the admin server last, so /readyz
//     and /metrics keep answering through the whole drain.
func shutdown(l *listener.Listener, admin *http.Server, draining *atomic.Bool,
	stopProbes context.CancelFunc, delay, drainTimeout time.Duration) {

	log.Printf("shutdown: signal received; readyz failing, serving for %v more", delay)
	draining.Store(true)
	l.StopKeepAlives()
	time.Sleep(delay)

	log.Printf("shutdown: draining in-flight requests (up to %v)", drainTimeout)
	ctx, cancel := context.WithTimeout(context.Background(), drainTimeout)
	defer cancel()
	if err := l.Shutdown(ctx); err != nil {
		// Requests still running at the deadline are cut off. Logged
		// rather than hidden: it means drainTimeout is too short for
		// the traffic, or something is hung.
		log.Printf("shutdown: drain incomplete: %v", err)
	}

	stopProbes()
	if admin != nil {
		actx, acancel := context.WithTimeout(context.Background(), time.Second)
		defer acancel()
		admin.Shutdown(actx)
	}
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

// serveAdmin starts the admin server in the background.
//
// A private registry rather than prometheus.DefaultRegisterer: the
// default is global state any imported package can write to, and it
// makes "what does snix export" impossible to answer by reading main.
//
// Go runtime and process collectors are included on purpose. Goroutine
// count is the cheapest leak detector there is for a proxy that spawns
// a goroutine per hedge, and GC pauses land inside measured latency.
//
// It also serves the two probes a supervisor polls:
//
//   - /healthz (liveness): "is this process able to answer at all?"
//     Deliberately checks nothing else, never the backends. A failing
//     liveness probe makes Kubernetes restart the pod, and if a
//     backend outage could fail it, every snix pod would be restarted
//     at once, turning a backend problem into a proxy outage too.
//   - /readyz (readiness): "should traffic be sent here?" 200 unless
//     draining. Not tied to backend health either (decided 16 Dec
//     2026): with no healthy backends, snix answering a fast, honest
//     503 beats every snix pod being pulled and clients getting
//     connection errors instead.
func serveAdmin(addr string, cs []prometheus.Collector, draining *atomic.Bool) *http.Server {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	reg.MustRegister(cs...)

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if draining.Load() {
			http.Error(w, "draining", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ready")
	})

	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		log.Printf("admin (metrics, healthz, readyz) on %s", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()
	return srv
}

// splitList parses a comma-separated flag, dropping blanks.
func splitList(s string) []string {
	var out []string
	for _, f := range strings.Split(s, ",") {
		if f = strings.TrimSpace(f); f != "" {
			out = append(out, f)
		}
	}
	return out
}
